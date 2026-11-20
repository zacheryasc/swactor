//! Synchronous facade for concrete Vast.ai API operations.
//!
//! The provider-I/O crate owns the Tokio runtime used to drive HTTP requests;
//! domain actors receive only operation results and never drive a runtime.

use crate::{
    CreateInstanceRequest, InstanceInfo, LabeledInstance, LifecyclePolicy, Offer,
    OfferBrowseCriteria, ProviderInstanceStatus, RunningInstance, SelectionPolicy, VastClient,
};
use std::time::Duration;

pub struct BlockingVastClient {
    client: VastClient,
    runtime: Option<tokio::runtime::Runtime>,
}

impl BlockingVastClient {
    pub fn new(client: VastClient) -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("build Vast.ai I/O runtime: {error}"))?;
        Ok(Self {
            client,
            runtime: Some(runtime),
        })
    }

    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime.as_ref().expect("Vast.ai I/O runtime is live")
    }

    pub fn browse_offers(&self, criteria: &OfferBrowseCriteria) -> Result<Vec<Offer>, String> {
        self.runtime().block_on(self.client.browse_offers(criteria))
    }

    pub fn find_offer(
        &self,
        criteria: &OfferBrowseCriteria,
        offer_id: u64,
    ) -> Result<Option<Offer>, String> {
        self.runtime()
            .block_on(self.client.find_offer(criteria, offer_id))
    }

    pub fn account_ssh_keys(&self) -> Result<String, String> {
        self.runtime().block_on(self.client.account_ssh_keys())
    }

    pub fn register_account_ssh_key(&self, public_key: &str) -> Result<(), String> {
        self.runtime()
            .block_on(self.client.register_account_ssh_key(public_key))
    }

    pub fn search_offers(
        &self,
        policy: &SelectionPolicy,
        target_count: u32,
    ) -> Result<Vec<Offer>, String> {
        self.runtime()
            .block_on(self.client.search_offers(policy, target_count))
    }

    pub fn create_instance(
        &self,
        request: &CreateInstanceRequest,
    ) -> Result<InstanceInfo, crate::CreateInstanceError> {
        self.runtime()
            .block_on(self.client.create_instance(request))
    }

    pub fn instance_status(&self, contract_id: u64) -> Result<ProviderInstanceStatus, String> {
        self.runtime()
            .block_on(self.client.instance_status(contract_id))
    }
    pub fn request_logs(&self, contract_id: u64) -> Result<String, String> {
        self.runtime()
            .block_on(self.client.request_logs(contract_id))
    }

    pub fn fetch_logs(&self, log_url: &str) -> Result<String, String> {
        self.runtime().block_on(self.client.fetch_logs(log_url))
    }

    pub fn list_by_label(&self, label: &str) -> Result<Vec<LabeledInstance>, String> {
        self.runtime().block_on(self.client.list_by_label(label))
    }

    pub fn list_by_label_with_retry(
        &self,
        label: &str,
        attempts: usize,
        pace: Duration,
    ) -> Result<Vec<LabeledInstance>, String> {
        // One owner budget includes all account requests and retry pacing.
        // Individual retries never manufacture another full request allowance.
        let deadline = VastClient::REQUEST_TIMEOUT * 4 + Duration::from_secs(180);
        self.runtime().block_on(
            self.client
                .execute("label discovery and retry pacing", async {
                    tokio::time::timeout(deadline, async {
                        let attempts = attempts.max(1);
                        for attempt in 0..attempts {
                            let instances = self.client.list_by_label(label).await?;
                            if !instances.is_empty() || attempt + 1 == attempts {
                                return Ok(instances);
                            }
                            tokio::time::sleep(pace).await;
                        }
                        unreachable!("at least one Vast.ai label lookup attempt runs")
                    })
                    .await
                    .map_err(|_| format!("Vast.ai label discovery deadline: {label}"))?
                }),
        )?
    }

    /// Paces repeated observations of one already-owned provider operation.
    /// This never decides lifecycle success or failure.
    pub fn pace_owned_reconciliation(&self, pace: Duration) {
        self.runtime().block_on(tokio::time::sleep(pace));
    }

    pub fn wait_for_ssh_endpoint(
        &self,
        contract_id: u64,
        labels: &std::collections::BTreeSet<String>,
        policy: &LifecyclePolicy,
    ) -> Result<RunningInstance, String> {
        self.runtime().block_on(
            self.client
                .wait_for_ssh_endpoint(contract_id, labels, policy),
        )
    }

    pub fn destroy_instance_with_retry(&self, contract_id: u64) -> Result<(), String> {
        self.runtime()
            .block_on(self.client.destroy_instance_with_retry(contract_id))
    }

    pub fn owned_census(
        &self,
        labels: &std::collections::BTreeSet<String>,
        known_ids: &std::collections::BTreeSet<u64>,
        fresh_after: std::time::Instant,
        deadline: Duration,
    ) -> Result<crate::OwnedCensus, String> {
        self.runtime().block_on(
            self.client
                .owned_census(labels, known_ids, fresh_after, deadline),
        )
    }

    pub fn cleanup_owned(
        &self,
        labels: &std::collections::BTreeSet<String>,
        known_ids: &std::collections::BTreeSet<u64>,
        deadline: Duration,
    ) -> Result<crate::OwnedCensus, String> {
        self.runtime()
            .block_on(self.client.cleanup_owned(labels, known_ids, deadline))
    }

    pub fn cleanup_owned_reconciled(
        &self,
        labels: &std::collections::BTreeSet<String>,
        known_ids: &std::collections::BTreeSet<u64>,
        unresolved_labels: &std::collections::BTreeSet<String>,
        deadline: Duration,
        record_discovery: &mut crate::teardown::DiscoveryRecorder<'_>,
    ) -> Result<crate::OwnedCensus, crate::teardown::CleanupFailure> {
        self.runtime()
            .block_on(self.client.cleanup_owned_reconciled(
                labels,
                known_ids,
                unresolved_labels,
                deadline,
                record_discovery,
            ))
    }

    pub fn cleanup_owned_labels(
        &self,
        labels: &std::collections::BTreeSet<String>,
        deadline: Duration,
    ) -> Result<(), String> {
        self.runtime()
            .block_on(self.client.cleanup_owned_labels(labels, deadline))
    }
}

impl Clone for BlockingVastClient {
    fn clone(&self) -> Self {
        Self::new(self.client.clone()).expect("clone Vast.ai I/O runtime")
    }
}

impl Drop for BlockingVastClient {
    fn drop(&mut self) {
        // Provider ownership can end inside an actor's asynchronous context.
        // Tokio's default runtime destructor blocks and panics in that context.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn blocking_client_drop_is_safe_inside_async_context() {
        let client =
            BlockingVastClient::new(VastClient::with_base_url("http://127.0.0.1:1", "unused"))
                .unwrap();
        let socket = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        socket.set_nonblocking(true).unwrap();
        let owned_listener = {
            let _entered = client.runtime().enter();
            tokio::net::TcpListener::from_std(socket).unwrap()
        };
        let owned_accept = owned_listener.accept();
        drop(client.clone());
        drop(client);
        assert!(
            owned_accept.await.is_err(),
            "owned I/O must observe the terminated reactor"
        );
        let caller_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = caller_listener.local_addr().unwrap();
        let (accepted, connected) = tokio::join!(
            caller_listener.accept(),
            tokio::net::TcpStream::connect(address),
        );
        assert!(accepted.is_ok(), "caller runtime must still accept I/O");
        assert!(connected.is_ok(), "caller runtime must still connect I/O");
    }
}
