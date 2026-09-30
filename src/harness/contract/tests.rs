use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::{Log, Request, Response};

/// Every fixture decodes as `T` and encodes back unchanged.
fn round_trips<T: Serialize + DeserializeOwned>(fixtures: &Value) {
    for fixture in fixtures.as_array().unwrap() {
        let decoded: T = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(&serde_json::to_value(decoded).unwrap(), fixture);
    }
}

#[test]
fn the_shared_fixtures_round_trip() {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/event_data.json")).unwrap();

    round_trips::<Request>(&fixtures["requests"]);
    round_trips::<Response>(&fixtures["responses"]);
    round_trips::<Log>(&fixtures["logs"]);
}
