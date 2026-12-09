use rowvane_core::{Error, Result};
use serde::Serialize;
use std::{
    io::{self, Write},
    time::Duration,
};

pub(crate) async fn wait_for_close() {
    let mut output = libc::pollfd {
        fd: libc::STDOUT_FILENO,
        events: libc::POLLOUT,
        revents: 0,
    };
    loop {
        // SAFETY: output is valid writable storage for a single descriptor and poll never blocks.
        let ready = unsafe { libc::poll(&mut output, 1, 0) };
        if ready > 0 && output.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

pub(crate) fn write_frame(frame: &impl Serialize) -> Result<bool> {
    let result = (|| -> io::Result<()> {
        let mut output = io::stdout().lock();
        serde_json::to_writer(&mut output, frame)?;
        writeln!(output)?;
        output.flush()
    })();
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(Error::new("WATCH_OUTPUT", error.to_string())),
    }
}
