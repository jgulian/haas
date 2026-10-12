use std::{env, fs};

use schemars::schema_for;

use super::Event;

const SCHEMA_FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/event_schema.json"
);

#[test]
fn the_event_schema_fixture_is_current() {
    let schema = serde_json::to_string_pretty(&schema_for!(Event)).unwrap() + "\n";
    if env::var_os("HAAS_BLESS").is_some() {
        fs::write(SCHEMA_FIXTURE, &schema).unwrap();
    }

    assert_eq!(
        fs::read_to_string(SCHEMA_FIXTURE).unwrap(),
        schema,
        "The Event schema changed: run `HAAS_BLESS=1 cargo test event_schema`, then \
         `uv run python scripts/sdk_types.py`"
    );
}
