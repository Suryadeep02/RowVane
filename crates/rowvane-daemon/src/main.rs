#[cfg(unix)]
fn main() -> std::process::ExitCode {
    rowvane_daemon::command_line(std::env::args_os().skip(1))
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("RowVane daemon requires a Unix platform");
    std::process::ExitCode::FAILURE
}
