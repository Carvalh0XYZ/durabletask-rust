//! The sign-in modules of the SDK with replacements for the network and tools.
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/browser.rs"]
mod browser;
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/chain.rs"]
mod chain;
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/managed.rs"]
mod managed;
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/powershell.rs"]
mod powershell;
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/process.rs"]
mod process;
#[allow(dead_code)]
#[path = "../../src/managed_transport/identity/provider.rs"]
mod provider;

#[path = "fakes.rs"]
mod fakes;

#[path = "browser.rs"]
mod browser_tests;
#[path = "chain.rs"]
mod chain_tests;
#[cfg(unix)]
#[path = "powershell.rs"]
mod powershell_tests;
