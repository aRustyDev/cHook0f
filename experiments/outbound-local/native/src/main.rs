use std::{borrow::Cow, io, time::Duration};

use chrono::{DateTime, Utc};
use hook0_client::{Event, Hook0Client, verify_webhook_signature_with_current_time};
use serde::Deserialize;
use url::Url;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum Probe {
    Send {
        base: Url,
        application: Uuid,
        token: String,
        id: Uuid,
        timestamp: DateTime<Utc>,
        payload: String,
        content_type: String,
        tier: String,
    },
    Verify {
        signature: String,
        payload: Vec<u8>,
        headers: Vec<(String, String)>,
        secret: String,
        now: DateTime<Utc>,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let probe: Probe = serde_json::from_reader(io::stdin().lock()).expect("invalid probe input");
    let accepted = match probe {
        Probe::Send {
            base,
            application,
            token,
            id,
            timestamp,
            payload,
            content_type,
            tier,
        } => {
            assert_eq!(base.scheme(), "http");
            assert_eq!(base.host_str(), Some("127.0.0.1"));
            let client =
                Hook0Client::new(base, application, &token).expect("invalid client fixture");
            let event = Event {
                event_id: Some(&id),
                event_type: "status.page.published",
                payload: Cow::Borrowed(&payload),
                payload_content_type: &content_type,
                metadata: None,
                occurred_at: Some(timestamp),
                labels: vec![("tier".into(), tier)],
            };
            client
                .send_event(&event)
                .await
                .is_ok_and(|event_id| event_id == id)
        }
        Probe::Verify {
            signature,
            payload,
            headers,
            secret,
            now,
        } => verify_webhook_signature_with_current_time(
            &signature,
            &payload,
            &headers,
            &secret,
            Duration::from_secs(300),
            now,
        )
        .is_ok(),
    };
    println!("{accepted}");
}
