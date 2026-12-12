#![cfg(unix)]

mod api;
mod backup_inventory;
mod bag_prefix;
mod boundary;
mod catalog_apply;
mod catalog_compare;
mod checkpoint_profile;
mod client_submit;
mod console;
mod demo;
mod doctor;
mod events;
mod gateway;
mod ingest;
mod json_size;
mod keyfile;
mod live_workspace;
mod relationships;
mod service_unit;
mod session;
mod snapshot_export;
mod snapshot_leases;
mod source_cli;
mod source_handoff;
mod startup_config;
mod table_cli;
mod transport;
mod view_cli;
mod watch_output;
mod watch_view;
mod workspace_init;
mod write_proof;
mod writer_pressure;

#[cfg(test)]
#[path = "../../../testkit/native_crash_supervisor.rs"]
mod supervisor;

pub use transport::Server;

mod cli;
pub use cli::command_line;
