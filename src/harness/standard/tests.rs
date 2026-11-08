use std::time::SystemTime;

use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::{
    FromHarness, Harness, HarnessConfiguration, MetadataUpdate, ROOT_AGENT_THREAD, ToHarness,
};
use crate::{
    domain::{Domain, FirecrackerSpecification, FirecrackerVm},
    harness::open_responses,
    testing,
};

async fn a_message_makes_a_model_call_and_an_interrupt_ends_its_turn<H: Harness>(
    answer_capability: fn(&Value) -> Option<Value>,
) {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: Vec::new(),
    };
    let mut harness = H::start(&setup, &vm).await.unwrap();
    let (to_harness, mut inbox) = mpsc::unbounded_channel();
    let (requests, mut from_harness) = mpsc::unbounded_channel();

    to_harness
        .send(ToHarness::Message("Say hi".into()))
        .unwrap();
    let driving = async move {
        let model_call =
            next_request_answering_capabilities(&mut from_harness, &to_harness, answer_capability)
                .await
                .unwrap();
        to_harness.send(ToHarness::Interrupt).unwrap();
        let ended =
            next_request_answering_capabilities(&mut from_harness, &to_harness, answer_capability)
                .await
                .unwrap();

        (model_call, ended)
    };
    let running = async {
        let ran = harness.run(&vm, &mut inbox, &requests).await;
        drop(requests);

        ran
    };
    let (ran, (model_call, ended)) = tokio::join!(running, driving);
    vm.kill().await;

    ran.unwrap();
    let FromHarness::ModelCall {
        thread, request, ..
    } = model_call
    else {
        panic!("The harness's first request is its model call");
    };
    assert_eq!(thread, ROOT_AGENT_THREAD);
    let Some(open_responses::Input::Items(input)) = request.input else {
        panic!("The harness sends its input as items");
    };
    let Some(open_responses::Item::Message(said)) = input.last() else {
        panic!("The harness's last input is the message");
    };
    assert_eq!(
        (&said.role, &said.content),
        (
            &open_responses::Role::User,
            &open_responses::Content::Parts(vec![open_responses::ContentPart::InputText {
                text: "Say hi".into()
            }])
        )
    );
    assert_eq!(
        ended,
        FromHarness::Metadata(MetadataUpdate::ThreadEnded(ROOT_AGENT_THREAD))
    );
}

async fn a_second_model_call_carries_the_first_message_and_its_answer<H: Harness>(
    answer_capability: fn(&Value) -> Option<Value>,
) {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: Vec::new(),
    };
    let mut harness = H::start(&setup, &vm).await.unwrap();
    let (to_harness, mut inbox) = mpsc::unbounded_channel();
    let (requests, mut from_harness) = mpsc::unbounded_channel();

    let talking = async move {
        let mut model_requests = Vec::new();
        for (message, answer) in [("Say hi", "hi"), ("Say bye", "bye")] {
            to_harness.send(ToHarness::Message(message.into())).unwrap();
            let Some(FromHarness::ModelCall { call, request, .. }) =
                next_request_answering_capabilities(
                    &mut from_harness,
                    &to_harness,
                    answer_capability,
                )
                .await
            else {
                panic!("A message makes a model call");
            };
            let item = open_responses::Item::Message(open_responses::Message {
                id: None,
                role: open_responses::Role::Assistant,
                content: open_responses::Content::Parts(vec![
                    open_responses::ContentPart::OutputText {
                        text: answer.into(),
                        annotations: Vec::new(),
                        logprobs: None,
                    },
                ]),
                status: None,
                phase: None,
            });
            let response = open_responses::Response {
                id: answer.into(),
                status: "completed".into(),
                output: vec![item],
                ..open_responses::Response::default()
            };
            to_harness
                .send(ToHarness::ModelAnswer { call, response })
                .unwrap();
            assert_eq!(
                next_request_answering_capabilities(
                    &mut from_harness,
                    &to_harness,
                    answer_capability
                )
                .await,
                Some(FromHarness::Metadata(MetadataUpdate::ThreadEnded(
                    ROOT_AGENT_THREAD
                )))
            );
            model_requests.push(request);
        }

        model_requests
    };
    let running = async {
        let ran = harness.run(&vm, &mut inbox, &requests).await;
        drop(requests);

        ran
    };
    let (ran, model_requests) = tokio::join!(running, talking);
    vm.kill().await;

    ran.unwrap();
    let Some(open_responses::Input::Items(input)) = &model_requests[1].input else {
        panic!("The harness sends its input as items");
    };
    let conversation: Vec<_> = input[input.len() - 3..]
        .iter()
        .map(|item| {
            let open_responses::Item::Message(message) = item else {
                panic!("The harness's conversation is messages");
            };
            (&message.role, &message.content)
        })
        .collect();
    assert_eq!(
        conversation,
        [
            (
                &open_responses::Role::User,
                &open_responses::Content::Parts(vec![open_responses::ContentPart::InputText {
                    text: "Say hi".into()
                }])
            ),
            (
                &open_responses::Role::Assistant,
                &open_responses::Content::Parts(vec![open_responses::ContentPart::OutputText {
                    text: "hi".into(),
                    annotations: Vec::new(),
                    logprobs: None,
                }])
            ),
            (
                &open_responses::Role::User,
                &open_responses::Content::Parts(vec![open_responses::ContentPart::InputText {
                    text: "Say bye".into()
                }])
            ),
        ]
    );
}

async fn a_client_tool_s_result_goes_back_to_the_model<H: Harness>(
    answer_capability: fn(&Value) -> Option<Value>,
) {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification {
        image: testing::alpine_firecracker(),
    };
    let vm = FirecrackerVm::boot(&specification, scratch.path(), SystemTime::now())
        .await
        .unwrap();
    let add = open_responses::FunctionTool {
        name: "add".into(),
        description: Some("Adds two numbers".into()),
        parameters: Some(json!({
            "type": "object",
            "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
            "required": ["a", "b"],
        })),
        strict: None,
    };
    let setup = HarnessConfiguration {
        model: "gpt-5.5".into(),
        tools: vec![add],
    };
    let mut harness = H::start(&setup, &vm).await.unwrap();
    let (to_harness, mut inbox) = mpsc::unbounded_channel();
    let (requests, mut from_harness) = mpsc::unbounded_channel();
    let call_add = open_responses::FunctionCall {
        id: None,
        call_id: "call_add".into(),
        name: "add".into(),
        arguments: r#"{"a":2,"b":3}"#.into(),
        status: None,
    };
    let added = open_responses::FunctionCallOutput {
        id: None,
        call_id: "call_add".into(),
        output: open_responses::Content::Text("5".into()),
        status: None,
    };
    let say_sum = open_responses::Item::Message(open_responses::Message {
        id: None,
        role: open_responses::Role::Assistant,
        content: open_responses::Content::Parts(vec![open_responses::ContentPart::OutputText {
            text: "2 + 3 is 5".into(),
            annotations: Vec::new(),
            logprobs: None,
        }]),
        status: None,
        phase: None,
    });

    let running = async {
        let ran = harness.run(&vm, &mut inbox, &requests).await;
        drop(requests);

        ran
    };
    let answering = async move {
        let mut model_answers = [
            open_responses::Item::FunctionCall(call_add.clone()),
            say_sum,
        ]
        .into_iter();
        let mut model_requests = Vec::new();
        let mut tool_calls = Vec::new();
        to_harness
            .send(ToHarness::Message("What's 2 + 3?".into()))
            .unwrap();
        loop {
            match next_request_answering_capabilities(
                &mut from_harness,
                &to_harness,
                answer_capability,
            )
            .await
            .unwrap()
            {
                FromHarness::ModelCall { call, request, .. } => {
                    let response = open_responses::Response {
                        id: format!("response_{}", model_requests.len()),
                        status: "completed".into(),
                        output: vec![model_answers.next().unwrap()],
                        ..open_responses::Response::default()
                    };
                    to_harness
                        .send(ToHarness::ModelAnswer { call, response })
                        .unwrap();
                    model_requests.push(request);
                }
                FromHarness::ClientToolCall {
                    call, tool_call, ..
                } => {
                    let result = added.clone();
                    to_harness
                        .send(ToHarness::ToolAnswer { call, result })
                        .unwrap();
                    tool_calls.push(tool_call);
                }
                FromHarness::Metadata(MetadataUpdate::ThreadEnded(ROOT_AGENT_THREAD)) => {
                    return (call_add, added, model_requests, tool_calls);
                }
                other => panic!("The harness sent {other:?}"),
            }
        }
    };
    let (ran, (call_add, added, model_requests, tool_calls)) = tokio::join!(running, answering);
    vm.kill().await;

    ran.unwrap();
    assert_eq!(tool_calls, [call_add.clone()]);
    assert_eq!(model_requests.len(), 2);
    let Some(open_responses::Input::Items(input)) = &model_requests[1].input else {
        panic!("The harness sends its input as items");
    };
    let mut replayed = input[input.len() - 2..].to_vec();
    if let [
        open_responses::Item::FunctionCall(called),
        open_responses::Item::FunctionCallOutput(answered),
    ] = &mut replayed[..]
    {
        called.id = None;
        answered.id = None;
    }
    assert_eq!(
        replayed,
        [
            open_responses::Item::FunctionCall(call_add),
            open_responses::Item::FunctionCallOutput(added)
        ]
    );
}

pub(crate) async fn next_request_answering_capabilities(
    from_harness: &mut mpsc::UnboundedReceiver<FromHarness>,
    to_harness: &mpsc::UnboundedSender<ToHarness>,
    answer_capability: fn(&Value) -> Option<Value>,
) -> Option<FromHarness> {
    loop {
        match from_harness.recv().await {
            Some(FromHarness::ToCapability {
                capability,
                message,
            }) => {
                if let Some(answer) = answer_capability(&message) {
                    to_harness
                        .send(ToHarness::FromCapability {
                            capability,
                            message: answer,
                        })
                        .unwrap();
                }
            }
            request => return request,
        }
    }
}

mod codex {
    use crate::harness::codex::{Codex, tests::answer_exec_server};

    #[tokio::test]
    async fn a_message_makes_a_model_call_and_an_interrupt_ends_its_turn() {
        super::a_message_makes_a_model_call_and_an_interrupt_ends_its_turn::<Codex>(
            answer_exec_server,
        )
        .await;
    }

    #[tokio::test]
    async fn a_second_model_call_carries_the_first_message_and_its_answer() {
        super::a_second_model_call_carries_the_first_message_and_its_answer::<Codex>(
            answer_exec_server,
        )
        .await;
    }

    #[tokio::test]
    async fn a_client_tool_s_result_goes_back_to_the_model() {
        super::a_client_tool_s_result_goes_back_to_the_model::<Codex>(answer_exec_server).await;
    }
}
