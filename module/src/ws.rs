use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::connect_async;
use tungstenite::Message;

use crate::message::{ClientMsg, ServerMsg};
use crate::state::{ChatState, write_publish};

pub async fn run(
    rx: std::sync::mpsc::Receiver<ClientMsg>,
    state: Arc<Mutex<ChatState>>,
    url: String,
) {
    let ws_stream = match connect_async(&url).await {
        Ok((ws, _)) => ws,
        Err(e) => {
            write_publish("echo_client_chat.error", Some(json!({ "message": format!("연결 실패: {}", e) })));
            return;
        }
    };

    let (mut sink, mut stream) = ws_stream.split();

    // rx는 동기 채널이므로 별도 태스크로 브릿지
    let (bridge_tx, mut bridge_rx) = tokio::sync::mpsc::channel::<ClientMsg>(64);
    let bridge_tx_clone = bridge_tx.clone();

    std::thread::spawn(move || {
        for msg in rx {
            if bridge_tx_clone.blocking_send(msg).is_err() {
                break;
            }
        }
    });
    drop(bridge_tx);

    loop {
        tokio::select! {
            msg = bridge_rx.recv() => match msg {
                Some(m) => {
                    match serde_json::to_string(&m) {
                        Ok(json) => {
                            if sink.send(Message::Text(json.into())).await.is_err() {
                                break;
                            }
                        }
                        Err(_) => {}
                    }
                }
                None => break,
            },

            frame = stream.next() => match frame {
                Some(Ok(Message::Text(t))) => {
                    match serde_json::from_str::<ServerMsg>(&t) {
                        Ok(msg) => handle_server_msg(msg, &state),
                        Err(_) => {}
                    }
                }
                Some(Ok(Message::Ping(data))) => {
                    let _ = sink.send(Message::Pong(data)).await;
                }
                Some(Ok(Message::Close(_))) | None => {
                    break;
                }
                Some(Err(_)) => {
                    break;
                }
                _ => {}
            }
        }
    }

    let _ = sink.close().await;

    {
        let mut s = state.lock().unwrap();
        s.connected = false;
        s.current_room = None;
        s.members.clear();
    }
    write_publish("echo_client_chat.disconnected", None);
}

fn handle_server_msg(msg: ServerMsg, state: &Arc<Mutex<ChatState>>) {
    match msg {
        ServerMsg::Connected { ref uuid, ref nickname } => {
            let mut s = state.lock().unwrap();
            s.connected = true;
            s.uuid = Some(uuid.clone());
            s.nickname = Some(nickname.clone());
            drop(s);
            write_publish("echo_client_chat.connected", Some(json!({
                "uuid": uuid,
                "nickname": nickname,
            })));
        }
        ServerMsg::Joined { ref room, ref members } => {
            let mut s = state.lock().unwrap();
            s.current_room = Some(room.clone());
            s.members = members.clone();
            drop(s);
            write_publish("echo_client_chat.joined", Some(json!({
                "room": room,
                "members": members,
            })));
        }
        ServerMsg::Left { ref room } => {
            let mut s = state.lock().unwrap();
            s.current_room = None;
            s.members.clear();
            drop(s);
            write_publish("echo_client_chat.left", Some(json!({ "room": room })));
        }
        ServerMsg::Message { ref from, ref room, ref text } => {
            write_publish("echo_client_chat.message", Some(json!({
                "from": from,
                "room": room,
                "text": text,
            })));
        }
        ServerMsg::UserJoined { ref display, ref room } => {
            write_publish("echo_client_chat.user_joined", Some(json!({
                "display": display,
                "room": room,
            })));
        }
        ServerMsg::UserLeft { ref display, ref room } => {
            write_publish("echo_client_chat.user_left", Some(json!({
                "display": display,
                "room": room,
            })));
        }
        ServerMsg::RoomList { ref rooms } => {
            write_publish("echo_client_chat.room_list", Some(json!({ "rooms": rooms })));
        }
        ServerMsg::Error { ref message } => {
            write_publish("echo_client_chat.error", Some(json!({ "message": message })));
        }
    }
}
