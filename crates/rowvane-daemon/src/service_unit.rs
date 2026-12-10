use crate::{boundary, cli::ServeConfig, snapshot_export::ResultFile};
use rowvane_core::{Error, Result, durable::Id};
use std::{
    env,
    io::{self, Write},
    path::Path,
};

pub(crate) fn prepare(
    config_path: &Path,
    destination: Option<&Path>,
    instance: Option<&Id>,
) -> Result<()> {
    let config_path = config_path.canonicalize().map_err(invalid_config)?;
    checked_config(&config_path)?;
    let daemon = env::current_exe()
        .and_then(|path| path.canonicalize())
        .map_err(|_| executable_path())?;
    let unit = render(&daemon, &config_path, instance)?;
    if let Some(destination) = destination {
        let stage = ResultFile::new(destination).map_err(output_error)?;
        let mut file = stage.data_file().map_err(output_error)?;
        file.write_all(unit.as_bytes()).map_err(output_error)?;
        file.sync_all().map_err(output_error)?;
        stage.publish(&file).map_err(output_error)?;
    } else {
        io::stdout()
            .lock()
            .write_all(unit.as_bytes())
            .map_err(|_| Error::new("SERVICE_OUTPUT", "could not print the prepared unit"))?;
    }
    Ok(())
}

pub(crate) fn checked_config(path: &Path) -> Result<ServeConfig> {
    let config = ServeConfig::read_private(path).map_err(invalid_config)?;
    boundary::loopback(config.bind)
        .map_err(|_| Error::new("BIND_NON_LOOPBACK", "choose a numeric loopback address"))?;
    if [&config.data_dir, &config.runtime_dir]
        .into_iter()
        .chain(&config.console_dir)
        .chain(&config.gateway_dir)
        .chain(&config.key_file)
        .any(|path| path.is_relative())
    {
        return Err(Error::new(
            "SERVICE_CONFIG",
            "use absolute workspace paths or set path_base to config_directory",
        ));
    }
    Ok(config)
}

fn render(daemon: &Path, config: &Path, instance: Option<&Id>) -> Result<String> {
    let daemon = path_text(daemon).ok_or_else(executable_path)?;
    // Debian's service parser checks the executable after unquoting it.
    if daemon.contains(['"', '\'', '\\']) {
        return Err(executable_path());
    }
    let config = path_text(config).ok_or_else(|| {
        Error::new(
            "SERVICE_CONFIG",
            "use a UTF-8 configuration path without control characters",
        )
    })?;
    let daemon = daemon.replace('%', "%%");
    let config = config
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%");
    let fence = instance.map_or_else(String::new, |id| {
        format!(" --expect-instance {}", id.as_str())
    });
    // The colon prefix disables systemd's environment substitution in the argument vector.
    Ok(format!(
        "[Unit]\nDescription=RowVane workspace\n\n[Service]\nType=exec\n\
         ExecStart=\":{daemon}\" serve --service-config \"{config}\"{fence}\n\
         Restart=on-failure\nRestartSec=2s\nUMask=0077\n\n[Install]\nWantedBy=default.target\n"
    ))
}

fn path_text(path: &Path) -> Option<&str> {
    path.to_str()
        .filter(|text| path.is_absolute() && !text.bytes().any(|byte| byte.is_ascii_control()))
}

fn executable_path() -> Error {
    Error::new(
        "SERVICE_EXECUTABLE",
        "use an installed executable path in UTF-8 without quotes, backslashes or control characters",
    )
}

fn invalid_config(_: impl std::fmt::Display) -> Error {
    Error::new(
        "SERVICE_CONFIG",
        "provide a valid owner-only workspace configuration file (0600 or 0400)",
    )
}

fn output_error(_: io::Error) -> Error {
    Error::new(
        "SERVICE_DESTINATION",
        "could not publish the unit at a new owner-only path",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    #[test]
    fn systemd_unit_preserves_whitespace_literal_percent_and_dollars_in_both_arguments() {
        let unit = render(
            Path::new("/opt/RowVane %i $HOME/rowvane-daemon"),
            Path::new("/srv/Reports %h ${USER} \"July\" \\ South/config.json"),
            None,
        )
        .unwrap();
        let command = unit
            .lines()
            .find(|line| line.starts_with("ExecStart="))
            .unwrap();
        assert_eq!(
            command,
            concat!(
                r#"ExecStart=":/opt/RowVane %%i $HOME/rowvane-daemon" serve --service-config "#,
                r#""/srv/Reports %%h ${USER} \"July\" \\ South/config.json""#,
            )
        );
    }

    #[test]
    fn service_unit_refuses_paths_systemd_cannot_use_or_serialize_safely() {
        let daemon = Path::new("/opt/RowVane/rowvane-daemon");
        let config = Path::new("/srv/Reports/config.json");
        for binary in [
            "relative/tool",
            "/opt/quoted ' path/tool",
            "/opt/quoted \" path/tool",
            "/opt/back\\slash/tool",
        ] {
            assert_eq!(
                render(Path::new(binary), config, None).unwrap_err().code,
                "SERVICE_EXECUTABLE"
            );
        }
        for invalid in [
            OsStr::new("/srv/foo\r\nRestart=always"),
            OsStr::from_bytes(b"/srv/non-utf8\xff"),
        ] {
            assert_eq!(
                render(daemon, Path::new(invalid), None).unwrap_err().code,
                "SERVICE_CONFIG"
            );
        }
    }
}
