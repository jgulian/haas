use clap::CommandFactory;

use super::Arguments;

#[test]
fn clap_finds_no_mistakes_in_any_subcommand_s_options() {
    Arguments::command().debug_assert();
}
