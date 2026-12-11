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
use dashboard::{DashboardHandle, RemoteTelemetry, SamplingDemand};
use distribution::peer_record_actor::PeerMap;
use distribution::types::MemberState;
use iroh::{EndpointAddr, PublicKey, RelayUrl};
use iroh_driver::{IrohDriver, TELEMETRY_ALPN};
use swactor::runtime::Runtime;
use swactor_engine::{EngineHandle, EngineMetrics, TaskSpawner};

use crate::cluster::Membership;
use crate::telemetry_access;
use switchboard::access::Access;
use switchboard::authority::Authority;

pub struct NodeTelemetry {
    endpoint: Arc<TelemetryEndpoint>,
    name: String,
}

pub struct TelemetryPeers {
    pub driver: Arc<IrohDriver>,
    pub dashboard: DashboardHandle,
    pub membership: Membership,
    pub access: Access,
    pub authority: std::sync::Arc<Authority>,
    pub peer_map: PeerMap,
    pub relay: Option<RelayUrl>,
    pub observability: crate::observability::Observability,
    pub metrics: Arc<EngineMetrics>,
}

impl NodeTelemetry {
    pub fn new(state: &Path, node: PublicKey, name: &str) -> Result<Self> {
        // A restarted producer must not reuse positions from its previous stream.
        // Like the identity key, this state belongs to exactly one running node.
        let generation = crate::generation::advance(state)?;

        let endpoint = TelemetryEndpoint::with_descriptor(
            StreamDescriptor {
                stream: StreamId::new(NodeId::new(node.to_string()), Lifetime(generation)),
                label: Some(name.to_owned()),
                origin: StreamOrigin::RemoteNode,
            },
            4096,
            4096,
        );
        // Every node may serve reconnecting collectors, so every producer
        // retains a bounded history. Admission and the `telemetry` capability
        // decide who may pull it.
        let endpoint = endpoint.with_retention(4096, 4 * 1024 * 1024);
        Ok(Self {
            endpoint: Arc::new(endpoint),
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
        demand: &SamplingDemand,
        period: Duration,
        resume: impl Fn(Option<State>, u64) -> State + Send + 'static,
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
            demand.subscribe(),
            resume,
            sample,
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
            access,
            authority,
            peer_map,
            relay,
            observability,
            metrics,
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
        let live_channels = [
            "runtime.pressure",
            "switchboard.wire",
            "switchboard.sessions",
            "switchboard.traffic",
        ]
        .map(|name| producer.register_channel(name, ChannelContent::JsonRecord { schema: None }));
        let mut live_seq = 0_u64;
        let mut live_drops = [0_u64; 4];
        // Independent engine-owned samplers keep blocking OS/GPU queries off
        // the membership loop. A slow probe cannot stall the other channels.
        let demand = dashboard.sampling_demand();
        self.spawn_sampler(
            tasks,
            engine,
            &demand,
            cpu::CPU_SAMPLE_INTERVAL,
            |_, _| cpu::CpuSampler::new([std::process::id()]),
            |mut sampler, seq| {
                let sample = sampler.sample(seq);
                (sampler, sample)
            },
        );
        self.spawn_sampler(
            tasks,
            engine,
            &demand,
            gpu::GPU_SAMPLE_INTERVAL,
            |cached, _| cached.unwrap_or_else(gpu::GpuSampler::default),
            |mut sampler, seq| {
                let sample = sampler.sample(seq);
                (sampler, sample)
            },
        );
        self.spawn_sampler(
            tasks,
            engine,
            &demand,
            memory::MEMORY_SAMPLE_INTERVAL,
            |_, _| (),
            |(), seq| ((), memory::sample(seq)),
        );
        self.spawn_sampler(
            tasks,
            engine,
            &demand,
            net::HOST_NET_SAMPLE_INTERVAL,
            |_, seq| seq,
            |epoch, seq| {
                let mut sample = net::sample(seq);
                sample.sampling_epoch = epoch;
                (epoch, sample)
            },
        );
        self.spawn_sampler(
            tasks,
            engine,
            &demand,
            storage::STORAGE_SAMPLE_INTERVAL,
            |_, _| (),
            |(), seq| ((), storage::sample(seq)),
        );
        let mut ingress = driver.ingress_changed();
        let started = Instant::now();
        let pulls = telemetry_access::MemberPulls::new(telemetry_access::MAX_PULL_SESSIONS, demand);
        let collection_engine = engine.clone();
        membership.mark_changed();
        tasks.spawn(async move {
            let _local = remote;
            let mut subscriptions = BTreeMap::new();
            loop {
                for (_, connection) in driver.drain_accepted_for_alpn(TELEMETRY_ALPN) {
                    telemetry_access::serve(
                        &connection_tasks, &collection_engine, connection, self.endpoint.clone(),
                        authority.clone(), &pulls, observability.clone(),
                    );
                }
                tokio::select! {
                    result = ingress.changed() => {
                        if result.is_err() { return; }
                    }
                    result = membership.changed() => {
                        if result.is_err() { return; }
                        let members = membership.borrow_and_update();
                        subscriptions.retain(|peer, _| members.get(peer) == Some(&MemberState::Alive));
                        for (peer, state) in members.iter() {
                            if *state != MemberState::Alive || *peer == driver.node_id() {
                                continue;
                            }
                            if !access.is_admitted(&PublicKey::from_bytes(&peer.0).expect("authenticated node identity")) {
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
                                    dashboard.clone(), observability.clone(),
                                ));
                            }
                        }
                    }
                    tick = ticks.recv() => {
                        if tick.is_none() { return; }
                        // The lifecycle actor owns the existing one-second sampling cadence.
                        live_seq = live_seq.saturating_add(1);
                        let mono = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        let pressure = crate::runtime_pressure::snapshot(&metrics.snapshot(), live_seq, mono);
                        if !crate::telemetry_egress::reject(&pressure) {
                            crate::live_publication::publish(pressure, &mut live_drops[0], |bytes| {
                                producer.submit_bytes(live_channels[0], bytes)
                            });
                        }
                        for (index, (_, record)) in observability.snapshots(live_seq, mono).into_iter().enumerate() {
                            if crate::telemetry_egress::reject(&record) {
                                continue;
                            }
                            crate::live_publication::publish(record, &mut live_drops[index + 1], |bytes| {
                                producer.submit_bytes(live_channels[index + 1], bytes)
                            });
                        }
                        for collector in subscriptions.values() { collector.retry(); }
                        let statuses = driver.join_statuses();
                        let members = membership.borrow();
                        let records = peer_map.records();
                        let mut visible: BTreeSet<_> = statuses
                            .keys()
                            .chain(members.keys())
                            .chain(records.keys())
                            .copied()
                            .collect();
                        visible.remove(&driver.node_id());
                        // The node-status projection reads transport, membership, and
                        // peer-map observations only. Local ACL and names never enter it.
                        let peers = visible
                            .iter()
                            .map(|id| {
                                let peer = PublicKey::from_bytes(&id.0)
                                    .expect("authenticated node identity");
                                let connected = driver.has_active_connection(id);
                                let record = records.get(id);
                                crate::telemetry_egress::PeerStatus {
                                    node_id: peer.to_string(),
                                    known: record.is_some(),
                                    label: record.and_then(|record| record.label.clone()),
                                    revision: record.map(|record| record.revision),
                                    relay_url: record.and_then(|record| record.relay_url.clone()),
                                    connected,
                                    membership_alive: members.get(id)
                                        == Some(&MemberState::Alive),
                                    join_phase: statuses
                                        .get(id)
                                        .map(|status| format!("{:?}", status.phase))
                                        .unwrap_or_else(|| {
                                            if connected { "Accepted" } else { "Waiting" }
                                                .to_owned()
                                        }),
                                }
                            })
                            .collect();
                        let snapshot = crate::telemetry_egress::node_status(
                            &crate::telemetry_egress::NodeStatus {
                                name: self.name.clone(),
                                version: crate::build_info::VERSION,
                                git_commit: crate::build_info::COMMIT,
                                git_dirty: crate::build_info::DIRTY,
                                node_id: driver.listen_addr(),
                                relay_url: driver
                                    .home_relay_url()
                                    .map(|url| url.as_str().to_owned()),
                                uptime_secs: started.elapsed().as_secs(),
                                directory_routes: driver.directory_route_count(),
                                peers,
                            },
                        );
                        if let Some(bytes) = crate::telemetry_egress::encode_json(&snapshot) {
                            producer.submit_bytes(status, bytes);
                        }
                        self.endpoint.tick();
                    }
                }
            }
        });
        wake
    }
}
