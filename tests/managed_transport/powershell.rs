//! Azure PowerShell without a shell and without a user.
use super::{
    powershell::PowerShell,
    process,
    provider::{self, Provider as _},
};
use azure_identity::Executor;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::{
    ffi::OsStr,
    io,
    os::unix::process::ExitStatusExt as _,
    process::{ExitStatus, Output},
    sync::{Arc, Mutex},
};

const SCOPE: &str = "https://durabletask.io/.default";
const PRIVATE: &str = "synthetic-private-output";

#[derive(Clone, Debug)]
enum Reply {
    Exit(i32, String, String),
    Fail(io::ErrorKind),
    Hang,
}

#[derive(Debug)]
struct Shell {
    reply: Reply,
    commands: Mutex<Vec<(String, Vec<String>)>>,
}

#[tonic::async_trait]
impl Executor for Shell {
    async fn run(&self, program: &OsStr, args: &[&OsStr]) -> io::Result<Output> {
        let text = |value: &OsStr| value.to_str().unwrap().to_owned();
        self.commands
            .lock()
            .unwrap()
            .push((text(program), args.iter().map(|arg| text(arg)).collect()));
        match self.reply.clone() {
            Reply::Exit(code, stdout, stderr) => Ok(Output {
                status: ExitStatus::from_raw(code << 8),
                stdout: stdout.into(),
                stderr: stderr.into(),
            }),
            Reply::Fail(kind) => Err(io::Error::new(kind, PRIVATE)),
            Reply::Hang => std::future::pending().await,
        }
    }
}

fn sign_in(tenant: &str, reply: Reply) -> (Result<PowerShell, provider::Failure>, Arc<Shell>) {
    let shell = Arc::new(Shell {
        reply,
        commands: Mutex::default(),
    });
    let limited = Arc::new(process::Limited(shell.clone()));
    (PowerShell::new(tenant.into(), limited), shell)
}

fn token(value: &str, expires_on: i64) -> Reply {
    let answer = serde_json::json!({ "Token": value, "ExpiresOn": expires_on });
    Reply::Exit(0, format!("{answer}\r\n"), PRIVATE.into())
}

#[tokio::test]
async fn command_carries_only_a_checked_tenant_and_resource() {
    for tenant in ["", "contoso.example"] {
        let (provider, shell) = sign_in(tenant, token("synthetic-token", 4_102_444_800));
        let access = provider.unwrap().token(SCOPE).await.ok().unwrap();
        assert_eq!(access.value, "synthetic-token");
        assert_eq!(access.expires_on, 4_102_444_800);
        let commands = shell.commands.lock().unwrap();
        let [(program, args)] = &commands[..] else {
            panic!("one command: {commands:?}");
        };
        assert_eq!(program, "pwsh");
        let units: Vec<_> = STANDARD
            .decode(args.last().unwrap())
            .unwrap()
            .as_chunks()
            .0
            .iter()
            .map(|unit| u16::from_le_bytes(*unit))
            .collect();
        let script = String::from_utf16(&units).unwrap();
        assert!(script.contains("'https://durabletask.io'"), "{script}");
        assert!(
            script.contains(&format!("$tenant = '{tenant}'")),
            "{script}"
        );
    }
    let quote = "x'; Remove-Item y; '";
    let (provider, _) = sign_in(quote, Reply::Hang);
    assert!(!provider.err().unwrap().reason.contains("Remove-Item"));
    let (provider, shell) = sign_in("", token("unused", 1));
    let provider = provider.unwrap();
    for scope in [quote, "", "https://durabletask.io/\u{2019}"] {
        let failure = provider.token(scope).await.err().unwrap();
        assert!(!failure.next && !failure.reason.contains("Remove-Item"));
    }
    assert!(shell.commands.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn failures_name_the_cause_without_the_output_of_the_tool() {
    let exit = |stderr: &str| Reply::Exit(1, PRIVATE.into(), format!("{PRIVATE} {stderr}"));
    for (reply, expected) in [
        (exit("Az.Accounts module not found"), "Az.Accounts"),
        (exit("Run Connect-AzAccount to login."), "Connect-AzAccount"),
        (exit(""), "refused"),
        (
            Reply::Exit(0, PRIVATE.into(), String::new()),
            "no valid token",
        ),
        (token("", 4_102_444_800), "no valid token"),
        (token(PRIVATE, 0), "no valid token"),
        (token(PRIVATE, -1), "no valid token"),
        (Reply::Fail(io::ErrorKind::NotFound), "PATH"),
        (
            Reply::Fail(io::ErrorKind::PermissionDenied),
            "could not run",
        ),
        // The paused clock moves to the time limit when nothing else can run.
        (Reply::Hang, "in time"),
    ] {
        let (provider, _) = sign_in("", reply.clone());
        let failure = provider.unwrap().token(SCOPE).await.err().unwrap();
        assert!(failure.reason.contains(expected), "{reply:?}: {failure:?}");
        assert!(!failure.reason.contains(PRIVATE), "{failure:?}");
        assert!(failure.next, "{reply:?}");
    }
}
