use serde::{Deserialize, Serialize};

use super::{items::Item, responses::Response};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub(crate) enum StreamEvent {
    #[serde(rename = "response.output_item.done")]
    OutputItemDone {
        sequence_number: u64,
        output_index: u64,
        item: Option<Item>,
    },
    #[serde(rename = "response.completed")]
    Completed {
        sequence_number: u64,
        response: Response,
    },
}

impl StreamEvent {
    pub(crate) fn server_sent_event(&self) -> String {
        let data = serde_json::to_value(self).expect("A stream event is JSON");
        let name = data["type"]
            .as_str()
            .expect("A stream event names its type");

        format!("event: {name}\ndata: {data}\n\n")
    }
}
