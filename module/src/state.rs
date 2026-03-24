use std::io::Write;
use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::message::{ClientMsg, MemberInfo};

pub struct ChatState {
    pub connected: bool,
    pub nickname: Option<String>,
    pub uuid: Option<String>,
    pub current_room: Option<String>,
    pub members: Vec<MemberInfo>,
}

impl ChatState {
    pub fn new() -> Self {
        Self {
            connected: false,
            nickname: None,
            uuid: None,
            current_room: None,
            members: Vec::new(),
        }
    }
}

pub struct SharedState {
    pub chat: Arc<Mutex<ChatState>>,
    pub ws_tx: Arc<Mutex<Option<std::sync::mpsc::SyncSender<ClientMsg>>>>,
}

impl SharedState {
    pub fn new() -> Self {
        Self {
            chat: Arc::new(Mutex::new(ChatState::new())),
            ws_tx: Arc::new(Mutex::new(None)),
        }
    }
}

/// stdout에 ModuleMsg::Publish를 직접 쓰는 헬퍼.
/// WS 스레드 포함 어느 스레드에서나 호출 가능 (stdout 내부 mutex로 보호됨).
pub fn write_publish(topic: &str, metadata: Option<Value>) {
    let msg = sdk::message::ModuleMsg::Publish { topic: topic.to_string(), metadata };
    let mut s = serde_json::to_string(&msg).unwrap_or_default();
    s.push('\n');
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    let _ = out.write_all(s.as_bytes());
    let _ = out.flush();
}
