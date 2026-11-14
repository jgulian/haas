use std::{pin::Pin, time::SystemTime};

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::mpsc;

use super::codex;
use domain::Domain;
use domain::capabilities::list::Capabilities;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use harness::{
    FromHarness, Harness, HarnessConfiguration, HarnessFault, MetadataUpdate, ROOT_AGENT_THREAD,
    ToHarness,
};
use network_relay::NetworkRelay;
use sessions::send_message_requests::UserMessage;

#[rstest]
#[case::codex(codex(Vec::new()))]
#[tokio::test]
async fn a_message_makes_a_model_call_and_an_interrupt_ends_its_turn(
    #[future(awt)]
    #[case]
    mut harness: RunningHarness,
) {
    // Request: the user asks the harness to say hi.
    harness.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "Say hi".into(),
        interrupt: false,
    }));

    // Request: the harness calls the model.
    let FromHarness::ModelCall {
        thread, request, ..
    } = harness.next_request().await
    else {
        panic!("The harness's first request is its model call");
    };

    // Request: the user interrupts the turn.
    harness.send(ToHarness::UserMessage(UserMessage::Interrupt));

    // Response: the harness ends its turn.
    let ended = harness.next_request().await;

    harness.finish().await.unwrap();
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

#[rstest]
#[case::codex(codex(Vec::new()))]
#[tokio::test]
async fn a_second_model_call_carries_the_first_message_and_its_answer(
    #[future(awt)]
    #[case]
    mut harness: RunningHarness,
) {
    let mut model_requests = Vec::new();
    for (message, answer) in [("Say hi", "hi"), ("Say bye", "bye")] {
        // Request: the user sends the message.
        harness.send(ToHarness::UserMessage(UserMessage::Steer {
            text: message.into(),
            interrupt: false,
        }));

        // Request: the harness calls the model.
        let FromHarness::ModelCall { call, request, .. } = harness.next_request().await else {
            panic!("A message makes a model call");
        };

        // Response: the model gives the answer.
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
        harness.send(ToHarness::ModelAnswer { call, response });

        // Response: the harness ends its turn.
        assert_eq!(
            harness.next_request().await,
            FromHarness::Metadata(MetadataUpdate::ThreadEnded(ROOT_AGENT_THREAD))
        );
        model_requests.push(request);
    }

    harness.finish().await.unwrap();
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

#[rstest]
#[case::codex(codex(vec![add_tool()]))]
#[tokio::test]
async fn a_client_tool_s_result_goes_back_to_the_model(
    #[future(awt)]
    #[case]
    mut harness: RunningHarness,
) {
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

    // Request: the user asks for a sum.
    harness.send(ToHarness::UserMessage(UserMessage::Steer {
        text: "What's 2 + 3?".into(),
        interrupt: false,
    }));

    // Request: the harness calls the model.
    let FromHarness::ModelCall { call, .. } = harness.next_request().await else {
        panic!("A message makes a model call");
    };

    // Response: the model calls the client's `add`.
    let response = open_responses::Response {
        id: "response_0".into(),
        status: "completed".into(),
        output: vec![open_responses::Item::FunctionCall(call_add.clone())],
        ..open_responses::Response::default()
    };
    harness.send(ToHarness::ModelAnswer { call, response });

    // Request: the harness calls the client's `add`.
    let FromHarness::ClientToolCall {
        call, tool_call, ..
    } = harness.next_request().await
    else {
        panic!("The model's tool call goes to the client");
    };

    // Response: the client's `add` gives 5.
    harness.send(ToHarness::ToolAnswer {
        call,
        result: added.clone(),
    });

    // Request: the harness calls the model with the tool's result.
    let FromHarness::ModelCall { call, request, .. } = harness.next_request().await else {
        panic!("A tool's result makes a model call");
    };

    // Response: the model says the sum.
    let response = open_responses::Response {
        id: "response_1".into(),
        status: "completed".into(),
        output: vec![say_sum],
        ..open_responses::Response::default()
    };
    harness.send(ToHarness::ModelAnswer { call, response });

    // Response: the harness ends its turn.
    assert_eq!(
        harness.next_request().await,
        FromHarness::Metadata(MetadataUpdate::ThreadEnded(ROOT_AGENT_THREAD))
    );

    harness.finish().await.unwrap();
    assert_eq!(tool_call, call_add);
    let Some(open_responses::Input::Items(input)) = &request.input else {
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

fn add_tool() -> open_responses::FunctionTool {
    open_responses::FunctionTool {
        name: "add".into(),
        description: Some("Adds two numbers".into()),
        parameters: Some(json!({
            "type": "object",
            "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
            "required": ["a", "b"],
        })),
        strict: None,
    }
}

pub(super) struct RunningHarness {
    to_harness: mpsc::UnboundedSender<ToHarness>,
    from_harness: mpsc::UnboundedReceiver<FromHarness>,
    answer_capability: fn(&Value) -> Option<Value>,
    running: Pin<Box<dyn Future<Output = Result<(), HarnessFault>>>>,
    _scratch: TempDir,
}

impl RunningHarness {
    pub(super) async fn start<H: Harness + 'static>(
        tools: Vec<open_responses::FunctionTool>,
        answer_capability: fn(&Value) -> Option<Value>,
    ) -> RunningHarness {
        let scratch = testing::scratch();
        let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
        let setup = HarnessConfiguration {
            model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools,
        };
        let mut capabilities = Capabilities::new();
        capabilities.add(NetworkRelay::new());
        H::setup_vm(&setup, &mut capabilities);
        let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
            .await
            .unwrap();
        vm.boot(SystemTime::now()).await.unwrap();
        let mut harness = H::start(&setup, &vm).await.unwrap();
        let (to_harness, mut inbox) = mpsc::unbounded_channel();
        let (requests, from_harness) = mpsc::unbounded_channel();
        let running = Box::pin(async move {
            let ran = harness.run(&vm, &mut inbox, &requests).await;
            vm.kill().await;

            ran
        });

        RunningHarness {
            to_harness,
            from_harness,
            answer_capability,
            running,
            _scratch: scratch,
        }
    }

    pub(super) fn send(&self, message: ToHarness) {
        self.to_harness.send(message).unwrap();
    }

    pub(super) async fn next_message(&mut self) -> FromHarness {
        tokio::select! {
            biased;
            ran = &mut self.running => panic!("The harness stopped with {ran:?}"),
            message = self.from_harness.recv() => {
                message.expect("A running harness can still send")
            }
        }
    }

    pub(super) async fn next_request(&mut self) -> FromHarness {
        loop {
            match self.next_message().await {
                FromHarness::ToCapability {
                    capability,
                    message,
                } => {
                    if let Some(answer) = (self.answer_capability)(&message) {
                        self.send(ToHarness::FromCapability {
                            capability,
                            message: answer,
                        });
                    }
                }
                request => return request,
            }
        }
    }

    pub(super) async fn finish(self) -> Result<(), HarnessFault> {
        drop(self.to_harness);

        self.running.await
    }
}
