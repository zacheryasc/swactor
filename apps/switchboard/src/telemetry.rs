use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ::telemetry::{
    ChannelContent, Lifetime, NodeId, Record, StreamDescriptor, StreamId, StreamOrigin,
    TelemetryEndpoint,
    hardware::{cpu, gpu, memory, net, spawn_blocking_sampler, storage},
};
use anyhow::Result;
use dashboard::{DashboardHandle, RemoteTelemetry};
use distribution::types::MemberState;
use iroh::{EndpointAddr, PublicKey, RelayUrl};
use iroh_driver::{IrohDriver, TELEMETRY_ALPN};
use serde_json::json;
use swactor::runtime::Runtime;
use swactor_engine::{EngineHandle, TaskSpawner};

use crate::cluster::Membership;
use crate::telemetry_access;

pub struct NodeTelemetry {
    endpoint: Arc<TelemetryEndpoint>,
    name: String,
}

pub struct TelemetryPeers {
    pub driver: Arc<IrohDriver>,
    pub dashboard: DashboardHandle,
    pub membership: Membership,
    pub operator: PublicKey,
    pub relay: Option<RelayUrl>,
}

impl NodeTelemetry {
    pub fn new(state: &Path, node: PublicKey, name: &str) -> Result<Self> {
        // A restarted producer must not reuse positions from its previous stream.
        // Like the identity key, this state belongs to exactly one running node.
        let generation = crate::generation::advance(state)?;

        Ok(Self {
            endpoint: Arc::new(
                TelemetryEndpoint::with_descriptor(
                    StreamDescriptor {
                        stream: StreamId::new(NodeId::new(node.to_string()), Lifetime(generation)),
                        label: Some(name.to_owned()),
                        origin: StreamOrigin::RemoteNode,
                    },
                    4096,
                    4096,
                )
                .with_retention(4096, 4 * 1024 * 1024),
            ),
            name: name.to_owned(),
        })
    }

    pub fn install_stats_hook(&self, runtime: &Runtime) {
        runtime.set_stats_hook(self.endpoint.producer().stats_hook());
    }

    fn spawn_sampler<State, Sample>(
        &self,
        tasks: &TaskSpawner,
        engine: &EngineHandle,
        period: Duration,
        state: State,
        sample: fn(State, u64) -> (State, Sample),
    ) where
        State: Send + 'static,
        Sample: Record + Send + 'static,
    {
        let producer = self.endpoint.producer();
        let channel = producer.register_record::<Sample>();
        let endpoint = self.endpoint.clone();
        spawn_blocking_sampler(
            tasks.clone(),
            engine.clone(),
            period,
            state,
            sample,
            || {},
            move |_, sample| {
                producer.submit_record(channel, &sample);
                endpoint.tick();
            },
        );
    }

    pub fn spawn(
        self,
        tasks: &TaskSpawner,
        engine: &EngineHandle,
        peers: TelemetryPeers,
    ) -> tokio::sync::mpsc::Sender<()> {
        let TelemetryPeers {
            driver,
            dashboard,
            membership,
            operator,
            relay,
        } = peers;
        let mut membership = membership;
        let (wake, mut ticks) = tokio::sync::mpsc::channel(1);
        let connection_tasks = tasks.clone();
        let producer = self.endpoint.producer();
        let status = producer.register_channel(
            "switchboard.node",
            ChannelContent::JsonRecord { schema: None },
        );
        let remote = RemoteTelemetry::new(tasks, engine, driver.endpoint(), dashboard.clone());
        remote.observe_local(&self.endpoint);
        // Independent engine-owned samplers keep blocking OS/GPU queries off
        // the membership loop. A slow probe cannot stall the other channels.
        self.spawn_sampler(
            tasks,
            engine,
            cpu::CPU_SAMPLE_INTERVAL,
            cpu::CpuSampler::new([std::process::id()]),
            |mut sampler, seq| {
                let sample = sampler.sample(seq);
                (sampler, sample)
            },
        );
        self.spawn_sampler(tasks, engine, gpu::GPU_SAMPLE_INTERVAL, (), |(), seq| {
            ((), gpu::sample(seq))
        });
        self.spawn_sampler(
            tasks,
            engine,
            memory::MEMORY_SAMPLE_INTERVAL,
            (),
            |(), seq| ((), memory::sample(seq)),
        );
        self.spawn_sampler(
            tasks,
            engine,
            net::HOST_NET_SAMPLE_INTERVAL,
            (),
            |(), seq| ((), net::sample(seq)),
        );
        self.spawn_sampler(
            tasks,
            engine,
            storage::STORAGE_SAMPLE_INTERVAL,
            (),
            |(), seq| ((), storage::sample(seq)),
        );
        let mut ingress = driver.ingress_changed();
        let started = Instant::now();
        let is_operator = driver.node_id().0 == *operator.as_bytes();
        let pull_slots = Arc::new(tokio::sync::Semaphore::new(
            telemetry_access::MAX_PULL_SESSIONS,
        ));
        let collection_engine = engine.clone();
        membership.mark_changed();
        tasks.spawn(async move {
            let _local = remote;
            let mut subscriptions = BTreeMap::new();
            loop {
                for (_, connection) in driver.drain_accepted_for_alpn(TELEMETRY_ALPN) {
                    telemetry_access::serve(
                        &connection_tasks, &collection_engine, connection, self.endpoint.clone(),
                        operator, is_operator, &pull_slots,
                    );
                }
                tokio::select! {
                    result = ingress.changed() => {
                        if result.is_err() { return; }
                    }
                    result = membership.changed(), if is_operator => {
                        if result.is_err() { return; }
                        let members = membership.borrow_and_update();
                        subscriptions.retain(|peer, _| members.get(peer) == Some(&MemberState::Alive));
                        for (peer, state) in members.iter() {
                            if *state != MemberState::Alive || *peer == driver.node_id() {
                                continue;
                            }
                            if subscriptions.len() >= telemetry_access::MAX_COLLECTORS { break; }
                            if let std::collections::btree_map::Entry::Vacant(entry) = subscriptions.entry(*peer) {
                                let key = PublicKey::from_bytes(&peer.0).expect("authenticated node identity");
                                // These are collector keys, not orchestration run/node identities.
                                let mut address = EndpointAddr::new(key);
                                if let Some(relay) = &relay {
                                    address = address.with_relay_url(relay.clone());
                                }
                                entry.insert(telemetry_access::collect(
                                    &connection_tasks, &collection_engine, driver.endpoint(), address,
                                    dashboard.clone(),
                                ));
                            }
                        }
                    }
                    tick = ticks.recv() => {
                        if tick.is_none() { return; }
                        for collector in subscriptions.values() { collector.retry(); }
                        let statuses = driver.join_statuses();
                        let members = membership.borrow();
                        let mut visible: BTreeSet<_> = statuses.keys().chain(members.keys()).copied().collect();
                        visible.remove(&driver.node_id());
                        let snapshot = json!({
                            "name": self.name,
                            "version": crate::build_info::VERSION,
                            "git_commit": crate::build_info::COMMIT,
                            "git_dirty": crate::build_info::DIRTY,
                            "node_id": driver.listen_addr(),
                            "relay_url": driver.home_relay_url().as_ref().map(|url| url.as_str()),
                            "operator_public_key": operator.to_string(),
                            "role": if is_operator { "operator" } else { "member" },
                            "uptime_secs": started.elapsed().as_secs(),
                            "directory_routes": driver.directory_route_count(),
                            "peers": visible.iter().map(|id| {
                                let peer = PublicKey::from_bytes(&id.0).expect("authenticated node identity");
                                let connected = driver.has_active_connection(id);
                                json!({
                                    "node_id": peer.to_string(),
                                    "role": if peer == operator { "operator" } else { "member" },
                                    "connected": connected,
                                    "membership": if members.get(id) == Some(&MemberState::Alive) { "alive" } else { "offline" },
                                    "join_phase": statuses.get(id).map(|status| format!("{:?}", status.phase)).unwrap_or_else(|| if connected { "Accepted" } else { "Waiting" }.to_owned()),
                                })
                            }).collect::<Vec<_>>()
                        });
                        producer.submit_bytes(status, serde_json::to_vec(&snapshot).expect("serialize node status"));
                        self.endpoint.tick();
                    }
                }
            }
        });
        wake
    }
}
