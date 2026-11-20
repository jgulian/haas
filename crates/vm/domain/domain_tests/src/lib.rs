//! The tests every domain passes. Each VM's crate runs them with its own VM.

pub mod capabilities;
pub mod domain;
pub mod guest_tools;
pub mod network_relay;

use ::guest_tools::GuestTools;

/// Defines every domain test for `$vm`, each booting `$specification`, with the given attributes
/// on each test, such as the tag that ignores them without the VM's feature.
#[macro_export]
macro_rules! define_domain_tests {
    ($(#[$attribute:meta])* $vm:ty, $specification:expr) => {
        $crate::define_domain_tests!(
            @module [$(#[$attribute])*] $vm, $specification, capabilities,
            [
                an_added_capability_s_program_echoes_the_host,
                a_message_sent_before_a_checkpoint_is_echoed_first_after_a_restore,
                a_file_put_on_the_drive_before_boot_is_in_the_guest,
                a_file_the_guest_writes_is_on_the_drive_after_shutdown,
                reading_a_file_the_drive_doesnt_have_is_not_found,
            ]
        );
        $crate::define_domain_tests!(
            @module [$(#[$attribute])*] $vm, $specification, domain,
            [
                a_checkpoint_pauses_the_domain_until_it_resumes,
                a_command_running_at_a_checkpoint_gives_its_output_after_a_restore,
                a_restored_guest_finds_its_files_where_it_left_them,
            ]
        );
        $crate::define_domain_tests!(
            @module [$(#[$attribute])*] $vm, $specification, guest_tools,
            [
                guest_tools_run_a_command_and_give_its_output,
                guest_tools_run_commands_in_parallel,
            ]
        );
        $crate::define_domain_tests!(
            @module [$(#[$attribute])*] $vm, $specification, network_relay,
            [
                a_guest_s_http_request_is_answered_by_the_host,
                a_route_hands_a_guest_s_connection_to_its_stream,
                a_guest_s_websocket_is_answered_by_the_host,
                a_host_s_connection_reaches_a_server_in_the_guest,
                requests_open_at_a_checkpoint_are_answered_the_same_after_a_restore,
            ]
        );
    };
    (
        @module $attributes:tt $vm:ty, $specification:expr, $module:ident,
        [$($test:ident),* $(,)?]
    ) => {
        mod $module {
            $(
                $crate::define_domain_tests!(@test $attributes $vm, $specification, $module, $test);
            )*
        }
    };
    (
        @test [$(#[$attribute:meta])*] $vm:ty, $specification:expr, $module:ident, $test:ident
    ) => {
        #[tokio::test]
        $(#[$attribute])*
        async fn $test() {
            $crate::$module::$test::<$vm>($specification).await;
        }
    };
}

async fn run_to_exit(guest_tools: &GuestTools, id: u64, input: &[u8]) -> (Vec<u8>, i32) {
    let mut input = input;
    let mut output = Vec::new();
    loop {
        let io = guest_tools.io(id, input).await.unwrap().unwrap();
        input = b"";
        output.extend(io.output);
        if let Some(exit) = io.exit {
            return (output, exit);
        }
    }
}
