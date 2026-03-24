use serde::{Deserialize, Serialize};
use serde_json::Value;

// Messages from Daemon to Module (SDK reads these from stdin)
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum DaemonCmd {
    Init { module_name: String, config: Value },
    Command { id: String, from: String, action: String },
    Event { topic: String, data: Value, publisher: String, timestamp: u64 },
    ShmCreated { key: String, handle: String },
    ShmFd { key: String, handle: String },
    Heartbeat { timestamp: u64 },
    Shutdown { force: bool, timeout: u64 },
    ShmError { key: String, code: String, message: String },
}

// Messages from Module to Daemon (SDK writes these to stdout)
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ModuleMsg {
    InitComplete,
    Ack { id: String },
    Error { id: String, code: String, message: String },
    Response { id: String, data: Option<Value> },
    Publish { topic: String, metadata: Option<Value> },
    SubscribeRequest { topic: String },
    UnsubscribeRequest { topic: String },
    Log { level: LogLevel, message: String },
    ShmCreate { size: u64 },
    ShmOpen { key: String },
    ShmRelease { key: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel { Error, Warn, Info }

pub fn serialize_msg(msg: &ModuleMsg) -> String {
    let mut s = serde_json::to_string(msg).unwrap_or_default();
    s.push('\n');
    s
}
