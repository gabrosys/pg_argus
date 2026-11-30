//! One server from `PG_ARGUS_PG_CONFIG`, run with `pg_ctl`.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The bootstrap superuser, which the load and the harness connect as.
pub const SUPERUSER: &str = "postgres";

/// Runs `command` and returns its standard output; the error names the
/// command and holds its standard error.
pub fn run(command: &mut Command) -> Result<String, String> {
    let line = format!("{command:?}");
    let output = command.output().map_err(|err| format!("{line}: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "{line}: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout).map_err(|err| format!("{line}: {err}"))
}

/// A server and its data directory. Dropping it stops the server.
#[derive(Debug)]
pub struct Server {
    bin: PathBuf,
    data: PathBuf,
    log: PathBuf,
    port: u16,
    running: bool,
}

impl Server {
    /// Creates the data directory `data` with initdb of `bin`; the server
    /// will listen on `port` and log to `log`. initdb refuses a directory
    /// that is not empty.
    pub fn init(bin: &Path, data: &Path, log: &Path, port: u16) -> Result<Self, String> {
        run(Command::new(bin.join("initdb"))
            .args(["-A", "trust", "-U", SUPERUSER, "-D"])
            .arg(data))?;
        Ok(Self {
            bin: bin.to_owned(),
            data: data.to_owned(),
            log: log.to_owned(),
            port,
            running: false,
        })
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.data
    }

    /// The server log.
    pub fn log(&self) -> &Path {
        &self.log
    }

    /// The TCP port on 127.0.0.1.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The postmaster's PID, the first line of `postmaster.pid`.
    pub fn pid(&self) -> Result<u32, String> {
        let path = self.data.join("postmaster.pid");
        let text =
            std::fs::read_to_string(&path).map_err(|err| format!("{}: {err}", path.display()))?;
        text.lines()
            .next()
            .and_then(|line| line.trim().parse().ok())
            .ok_or_else(|| format!("{}: no PID in {text:?}", path.display()))
    }

    /// The directory of the server's programs.
    pub fn bin(&self) -> &Path {
        &self.bin
    }

    /// A command of the server's programs, `pgbench` or `psql`, with the
    /// connection options of the bootstrap superuser.
    pub fn client(&self, program: &str) -> Command {
        let mut command = Command::new(self.bin.join(program));
        command
            .args(["-h", "127.0.0.1", "-p"])
            .arg(self.port.to_string())
            .args(["-U", SUPERUSER]);
        command
    }

    /// Starts the server and waits until it accepts connections.
    pub fn start(&mut self) -> Result<(), String> {
        run(self.pg_ctl("start").arg("-l").arg(&self.log))?;
        self.running = true;
        Ok(())
    }

    /// Stops the server with a fast shutdown and waits for it.
    pub fn stop(&mut self) -> Result<(), String> {
        run(self.pg_ctl("stop").args(["-m", "fast"]))?;
        self.running = false;
        Ok(())
    }

    fn pg_ctl(&self, action: &str) -> Command {
        let mut command = Command::new(self.bin.join("pg_ctl"));
        command.args([action, "-w", "-D"]).arg(&self.data);
        command
    }

    /// Runs each of `statements` in database `database` as its own
    /// transaction, so that `CREATE DATABASE` can be one; returns the
    /// unaligned output.
    pub fn psql<S: AsRef<OsStr>>(
        &self,
        database: &str,
        statements: &[S],
    ) -> Result<String, String> {
        let mut command = self.client("psql");
        command.args([
            "-X",
            "-q",
            "-A",
            "-t",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            database,
        ]);
        for statement in statements {
            command.arg("-c").arg(statement);
        }
        run(&mut command)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.running {
            // Best effort on the way out: the error, if any, is the one being
            // returned already.
            let _ = self.stop();
        }
    }
}
