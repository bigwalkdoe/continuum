//! `continuum-mcp` binary: exposes the Continuum memory tools as an MCP
//! stdio JSON-RPC 2.0 server, proxying to the admin HTTP API.

use std::process::ExitCode;

fn main() -> ExitCode {
    if let Err(error) = continuum_mcp::run_stdio() {
        eprintln!("continuum-mcp: {error}");
        ExitCode::from(1)
    } else {
        ExitCode::from(0)
    }
}
