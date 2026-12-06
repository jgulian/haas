use std::{any::type_name, marker::PhantomData, path::Path};

use async_trait::async_trait;
use reqwest::Client;
use rmpv::Value;

use super::config::HarnessConfiguration;
use super::mcp::{self, MCP_PATH};
use super::model::{self, MODEL_PATH};
use crate::ModelTranslator;
use domain::{DriveError, Fault, PROGRAMS, shell::GuestCommand};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

/// Loopback TCP port `harness.py` listens on inside the guest for `/mcp/` and `/v1/` requests.
pub const PORT: u16 = 8081;

const CHANNEL_NAME: &str = "harness";

/// Shared harness capability serving the host-side model (`/v1/`) and MCP (`/mcp/`) proxies over
/// the `harness` guest channel.
pub struct HarnessCapability<T: ModelTranslator> {
    config: HarnessConfiguration,
    client: Client,
    control: Control,
    translator: PhantomData<fn() -> T>,
}

#[async_trait]
impl<T: ModelTranslator> Capability for HarnessCapability<T> {
    fn name() -> &'static str {
        type_name::<HarnessCapability<T>>()
    }

    fn load(state: Value, control: Control) -> Self {
        HarnessCapability {
            config: HarnessConfiguration::from(state),
            client: Client::new(),
            control,
            translator: PhantomData,
        }
    }

    fn save(&self) -> Value {
        Value::from(self.config.clone())
    }

    fn on_prepare(&mut self) -> Result<(), Fault> {
        let mut drive = self
            .control
            .drive()
            .expect("A machine's drive is offline during prepare");
        drive
            .write(
                &Path::new(PROGRAMS).join("harness.py"),
                include_bytes!("harness.py"),
            )
            .map_err(|error| match error {
                DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for harness"),
                error => panic!("Putting harness on the drive only fails on a full disk: {error:?}"),
            })?;
        drop(drive);
        self.control.open_channel(CHANNEL_NAME);

        Ok(())
    }

    async fn on_boot(&self) -> Result<(), Fault> {
        let mut shell = self
            .control
            .shell()
            .await
            .expect("A machine's shell is available on boot");
        let start = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/harness.py" </dev/null >/dev/null 2>&1"#,
            PROGRAMS,
        ]);
        shell.run(&start).await?.succeeded()?;

        Ok(())
    }

    async fn on_channel_message(&self, channel: &str, message: Value) -> Result<(), Fault> {
        assert_eq!(
            channel, CHANNEL_NAME,
            "HarnessCapability only receives messages from its own channel"
        );
        let (id, method, path, headers, body) = parse_request(&message)?;

        let (status, response_headers, response_body) = if path.starts_with(MCP_PATH) {
            mcp::handle_request(
                &self.client,
                &self.config.mcp_servers,
                &method,
                &path,
                &headers,
                body,
            )
            .await
        } else if path.starts_with(MODEL_PATH) {
            model::handle_request::<T>(
                &self.client,
                &self.config.model_request_handler,
                &method,
                &body,
            )
            .await?
        } else {
            (404, Vec::new(), Vec::new())
        };

        let reply = encode_response(id, status, response_headers, response_body);
        self.control
            .send_message(MessageTarget::Channel(CHANNEL_NAME.to_owned()), reply);

        Ok(())
    }

    async fn on_capability_message(
        &self,
        _sender: CapabilityAddress,
        _message: Value,
    ) -> Result<(), Fault> {
        panic!("HarnessCapability doesn't receive capability messages");
    }
}

fn parse_request(
    message: &Value,
) -> Result<(u64, String, String, Vec<(String, String)>, Vec<u8>), Fault> {
    let invalid = || Fault::Guest("harness: A message that isn't an HTTP request");
    let id = message["id"].as_u64().ok_or_else(invalid)?;
    let method = message["method"].as_str().ok_or_else(invalid)?.to_owned();
    let path = message["path"].as_str().ok_or_else(invalid)?.to_owned();
    let headers = message["headers"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|pair| {
            let pair = pair.as_array().ok_or_else(invalid)?;
            if pair.len() != 2 {
                return Err(invalid());
            }
            let name = pair[0].as_str().ok_or_else(invalid)?.to_owned();
            let value = pair[1].as_str().ok_or_else(invalid)?.to_owned();
            Ok((name, value))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let body = message["body"].as_slice().ok_or_else(invalid)?.to_vec();

    Ok((id, method, path, headers, body))
}

fn encode_response(
    id: u64,
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> Value {
    let headers = headers
        .into_iter()
        .map(|(name, value)| Value::Array(vec![Value::from(name), Value::from(value)]))
        .collect();

    Value::Map(vec![
        (Value::from("id"), Value::from(id)),
        (Value::from("status"), Value::from(status)),
        (Value::from("headers"), Value::Array(headers)),
        (Value::from("body"), Value::Binary(body)),
    ])
}
