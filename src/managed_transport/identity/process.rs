//! Run a developer tool with a time limit. A tool that is too slow is stopped.
use azure_identity::Executor;
use std::{
    ffi::OsStr,
    io,
    pin::pin,
    process::{Output, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

const LIMIT: Duration = Duration::from_secs(10);
/// A background child of the tool can keep the output open after the tool ends.
const OUTPUT_GRACE: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub(super) struct Limited(pub(super) Arc<dyn Executor>);

#[tonic::async_trait]
impl Executor for Limited {
    async fn run(&self, program: &OsStr, args: &[&OsStr]) -> io::Result<Output> {
        timeout(LIMIT, self.0.run(program, args))
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }
}

#[derive(Debug)]
pub(super) struct Tool;

#[tonic::async_trait]
impl Executor for Tool {
    async fn run(&self, program: &OsStr, args: &[&OsStr]) -> io::Result<Output> {
        let mut command = Command::new(program);
        // Do not let a file in the current directory of the host take part.
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SYSTEMROOT") {
            command.current_dir(root);
        }
        #[cfg(not(windows))]
        command.current_dir("/bin");
        let mut child = command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let missing = || io::Error::other("tool output is not available");
        let mut out = child.stdout.take().ok_or_else(missing)?;
        let mut err = child.stderr.take().ok_or_else(missing)?;
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        let status = {
            let mut read = pin!(async {
                tokio::try_join!(out.read_to_end(&mut stdout), err.read_to_end(&mut stderr))
            });
            tokio::select! {
                result = &mut read => {
                    result?;
                    child.wait().await?
                }
                status = child.wait() => {
                    if let Ok(result) = timeout(OUTPUT_GRACE, read).await {
                        result?;
                    }
                    status?
                }
            }
        };
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    }
}
