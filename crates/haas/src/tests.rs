use clap::{CommandFactory, Parser};

use super::{Arguments, StoreLocation};

#[test]
fn clap_finds_no_mistakes_in_any_subcommand_s_options() {
    Arguments::command().debug_assert();
}

#[test]
fn the_file_store_option_selects_an_s3_bucket_and_prefix() {
    let args = Arguments::try_parse_from([
        "haas",
        "--postgres-url",
        "postgres://localhost/haas",
        "--file-store",
        "s3://haas-image/checkpoints/test",
        "api",
        "--api-address",
        "127.0.0.1:0",
    ])
    .unwrap();

    assert_eq!(
        args.file_store,
        StoreLocation::S3 {
            bucket: "haas-image".to_owned(),
            prefix: "checkpoints/test".to_owned(),
        }
    );
}
