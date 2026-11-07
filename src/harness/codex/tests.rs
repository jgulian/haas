use std::time::SystemTime;

use serde_json::json;

use super::Codex;
use crate::{
    domain::{Domain, FirecrackerSpecification, FirecrackerVm},
    harness::{
        open_responses,
        standard::{Harness, HarnessConfiguration, HarnessFault},
    },
    testing,
};

#[tokio::test]
async fn a_tool_without_a_description_is_unsupported() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let add = open_responses::FunctionTool {
        name: "add".into(),
        description: None,
        parameters: Some(json!({"type": "object", "properties": {}})),
        strict: None,
    };
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: vec![add],
    };

    let started = Codex::start(&setup, &vm).await;
    vm.kill().await;

    let Err(HarnessFault::Unsupported(detail)) = started else {
        panic!("Codex doesn't start with a tool it can't take");
    };
    assert_eq!(
        detail,
        r#"Codex needs a description and parameters for the tool "add""#
    );
}
