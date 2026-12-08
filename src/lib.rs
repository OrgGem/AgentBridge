//! Agent Bridge native Unix client, broker and MCP server.
pub mod adapters;
pub mod admin;
pub mod broker;
pub mod cli;
pub mod hook;
pub mod mcp;
pub mod sessions;
pub mod usage;
pub mod wire;

pub const BUILD_ID: &str = env!("AGENT_BRIDGE_BUILD");
