mod message;
mod state;
mod ws;

use std::sync::{Arc, Mutex};

use serde_json::json;
use uuid::Uuid;

use sdk::ModuleBuilder;
use sdk::message::LogLevel;
use message::ClientMsg;
use state::SharedState;

fn main() {
    let shared = Arc::new(Mutex::new(SharedState::new()));

    let s1 = shared.clone();
    let s2 = shared.clone();
    let s3 = shared.clone();
    let s4 = shared.clone();
    let s5 = shared.clone();
    let s6 = shared.clone();
    let s7 = shared.clone();
    let s8 = shared.clone();

    ModuleBuilder::new("echo_client_chat")
        .on_init(move |_ctx, _config| {
            // SharedState는 이미 초기화됨. 추가 설정 필요 시 config에서 읽으면 됨.
            Ok(())
        })
        .on_command("connect", move |ctx, _id, payload| {
            let server_url = payload["server_url"]
                .as_str()
                .ok_or("missing server_url")?
                .to_string();
            let nickname = payload["nickname"]
                .as_str()
                .ok_or("missing nickname")?
                .to_string();
            let uuid = Uuid::new_v4().to_string();

            let (tx, rx) = std::sync::mpsc::sync_channel::<ClientMsg>(64);

            {
                let shared = s1.lock().unwrap();
                let mut ws_tx = shared.ws_tx.lock().unwrap();
                if ws_tx.is_some() {
                    return Err("already connected".to_string());
                }
                *ws_tx = Some(tx.clone());
            }

            let chat_state = {
                let shared = s1.lock().unwrap();
                shared.chat.clone()
            };
            let ws_tx_arc = {
                let shared = s1.lock().unwrap();
                shared.ws_tx.clone()
            };

            std::thread::spawn(move || {
                let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
                rt.block_on(ws::run(rx, chat_state, server_url));
                // WS 태스크 종료 시 채널 정리
                let mut ws_tx = ws_tx_arc.lock().unwrap();
                *ws_tx = None;
            });

            // Connect 메시지 즉시 전송
            {
                let shared = s1.lock().unwrap();
                let ws_tx = shared.ws_tx.lock().unwrap();
                if let Some(ref tx) = *ws_tx {
                    let _ = tx.try_send(ClientMsg::Connect { uuid: uuid.clone(), nickname: nickname.clone() });
                }
            }

            ctx.log(LogLevel::Info, &format!("connecting as {} ({})", nickname, &uuid[..8]));
            Ok(json!({ "status": "ok", "uuid": uuid }))
        })
        .on_command("join", move |_ctx, _id, payload| {
            let room = payload["room"]
                .as_str()
                .ok_or("missing room")?
                .to_string();
            send_ws_msg(&s2, ClientMsg::Join { room })?;
            Ok(json!({ "status": "ok" }))
        })
        .on_command("leave", move |_ctx, _id, _payload| {
            send_ws_msg(&s3, ClientMsg::Leave)?;
            Ok(json!({ "status": "ok" }))
        })
        .on_command("send", move |_ctx, _id, payload| {
            let text = payload["text"]
                .as_str()
                .ok_or("missing text")?
                .to_string();
            send_ws_msg(&s4, ClientMsg::Message { text })?;
            Ok(json!({ "status": "ok" }))
        })
        .on_command("list", move |_ctx, _id, _payload| {
            send_ws_msg(&s5, ClientMsg::List)?;
            Ok(json!({ "status": "ok" }))
        })
        .on_command("state", move |_ctx, _id, _payload| {
            let shared = s6.lock().unwrap();
            let chat = shared.chat.lock().unwrap();
            Ok(json!({
                "connected": chat.connected,
                "nickname": chat.nickname,
                "uuid": chat.uuid,
                "current_room": chat.current_room,
                "members": chat.members,
            }))
        })
        .on_command("disconnect", move |_ctx, _id, _payload| {
            let shared = s7.lock().unwrap();
            let mut ws_tx = shared.ws_tx.lock().unwrap();
            *ws_tx = None; // 채널 drop → WS 태스크 종료
            Ok(json!({ "status": "ok" }))
        })
        .on_command("help", move |_ctx, _id, _payload| {
            Ok(json!([
                { "command": "connect",    "args": "<server_url>",  "description": "connect to chat server (nickname = logged-in username)" },
                { "command": "join",       "args": "<room>",        "description": "join a room (created if not exists)" },
                { "command": "leave",      "args": "",              "description": "leave current room" },
                { "command": "send",       "args": "<text>",        "description": "send a message to current room" },
                { "command": "list",       "args": "",              "description": "list available rooms" },
                { "command": "state",      "args": "",              "description": "show current connection state" },
                { "command": "disconnect", "args": "",              "description": "disconnect from chat server" },
                { "command": "help",       "args": "",              "description": "show this help" }
            ]))
        })
        .on_shutdown(move |_ctx| {
            let shared = s8.lock().unwrap();
            let mut ws_tx = shared.ws_tx.lock().unwrap();
            *ws_tx = None;
        })
        .run()
}

fn send_ws_msg(shared: &Arc<Mutex<SharedState>>, msg: ClientMsg) -> Result<(), String> {
    let shared = shared.lock().unwrap();
    let ws_tx = shared.ws_tx.lock().unwrap();
    match &*ws_tx {
        Some(tx) => tx.try_send(msg).map_err(|e| e.to_string()),
        None => Err("not connected".to_string()),
    }
}
