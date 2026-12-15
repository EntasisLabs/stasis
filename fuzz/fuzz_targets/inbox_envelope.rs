#![no_main]

use libfuzzer_sys::fuzz_target;
use stasis::application::runtime::inbound_trigger::decode_inbound_json;
use stasis::domain::runtime::inbound_trigger::InboundProtocol;
use stasis::domain::runtime::remote_job_envelope::RemoteJobEnvelope;

fuzz_target!(|data: &[u8]| {
    for protocol in [
        InboundProtocol::HttpWebhook,
        InboundProtocol::Tcp,
        InboundProtocol::Kafka,
        InboundProtocol::RabbitMq,
        InboundProtocol::InMemory,
    ] {
        let _ = decode_inbound_json(protocol, data);
    }
    let _ = serde_json::from_slice::<RemoteJobEnvelope>(data);
});
