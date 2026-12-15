#![no_main]

use libfuzzer_sys::fuzz_target;
use stasis::domain::runtime::federation::{
    FederatedSignalEnvelope, FederatedTerminalResult, verify_federated_signal,
    verify_federated_terminal_result,
};
use stasis::domain::runtime::remote_job_envelope::{
    RemoteJobEnvelope, verify_remote_job_envelope,
};

const KEY: &[u8] = b"fuzz-federation-key";

fuzz_target!(|data: &[u8]| {
    if let Ok(envelope) = serde_json::from_slice::<FederatedSignalEnvelope>(data) {
        let _ = verify_federated_signal(&envelope, KEY);
    }
    if let Ok(result) = serde_json::from_slice::<FederatedTerminalResult>(data) {
        let _ = verify_federated_terminal_result(&result, KEY);
    }
    if let Ok(envelope) = serde_json::from_slice::<RemoteJobEnvelope>(data) {
        let _ = verify_remote_job_envelope(&envelope, KEY);
    }
});
