use std::{env, fs};

use utoipa::OpenApi;

use super::ApiDoc;

const OPENAPI_FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/openapi.json");

#[test]
fn the_openapi_fixture_is_current() {
    let description = ApiDoc::openapi().to_pretty_json().unwrap() + "\n";
    if env::var_os("HAAS_BLESS").is_some() {
        fs::write(OPENAPI_FIXTURE, &description).unwrap();
    }

    assert_eq!(
        fs::read_to_string(OPENAPI_FIXTURE).unwrap(),
        description,
        "The API changed: run `HAAS_BLESS=1 cargo test openapi`, then \
         `uv run python scripts/sdk_types.py`"
    );
}
