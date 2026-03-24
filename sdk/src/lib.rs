pub mod message;

use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use serde_json::Value;
use message::{DaemonCmd, ModuleMsg, LogLevel, serialize_msg};
extern crate libc;

struct SdkWriter;

impl SdkWriter {
    fn write(msg: &ModuleMsg) {
        let line = serialize_msg(msg);
        let stdout = io::stdout();
        let mut out = stdout.lock();
        let _ = out.write_all(line.as_bytes());
        let _ = out.flush();
    }
}

pub struct ModuleContext {
    pub name: String,
}

impl ModuleContext {
    pub fn respond(&self, id: &str, data: Value) {
        SdkWriter::write(&ModuleMsg::Response { id: id.to_string(), data: Some(data) });
    }

    pub fn error(&self, id: &str, code: &str, message: &str) {
        SdkWriter::write(&ModuleMsg::Error {
            id: id.to_string(), code: code.to_string(), message: message.to_string(),
        });
    }

    pub fn publish(&self, topic: &str, metadata: Option<Value>) {
        SdkWriter::write(&ModuleMsg::Publish { topic: topic.to_string(), metadata });
    }

    /// Subscribe to a bus topic pattern.
    ///
    /// Convention (§9.7): Bus subscriptions should be made inside `on_init`. If a module
    /// restarts, `on_init` is re-called and subscriptions are re-established automatically.
    /// Subscriptions made outside `on_init` are lost on module restart.
    pub fn bus_subscribe(&self, pattern: &str) {
        SdkWriter::write(&ModuleMsg::SubscribeRequest { topic: pattern.to_string() });
    }

    pub fn bus_unsubscribe(&self, pattern: &str) {
        SdkWriter::write(&ModuleMsg::UnsubscribeRequest { topic: pattern.to_string() });
    }

    pub fn shm_create(&self, size: u64) {
        SdkWriter::write(&ModuleMsg::ShmCreate { size });
    }

    pub fn shm_open(&self, key: &str) {
        SdkWriter::write(&ModuleMsg::ShmOpen { key: key.to_string() });
    }

    pub fn shm_release(&self, key: &str) {
        SdkWriter::write(&ModuleMsg::ShmRelease { key: key.to_string() });
    }

    pub fn log(&self, level: LogLevel, message: &str) {
        SdkWriter::write(&ModuleMsg::Log { level, message: message.to_string() });
    }
}

type InitHandler = Box<dyn Fn(&ModuleContext, Value) -> Result<(), String> + Send>;
type CommandHandler = Box<dyn Fn(&ModuleContext, &str, Value) -> Result<Value, String> + Send>;
type EventHandler = Box<dyn Fn(&ModuleContext, &str, Value) + Send>;
type ShutdownHandler = Box<dyn Fn(&ModuleContext) + Send>;
type ShmCreatedHandler = Box<dyn Fn(&ModuleContext, &str, &mut [u8]) + Send>;
type ShmFdHandler = Box<dyn Fn(&ModuleContext, &str, &[u8]) + Send>;

pub struct ModuleBuilder {
    name: String,
    on_init: Option<InitHandler>,
    on_shutdown: Option<ShutdownHandler>,
    command_handlers: HashMap<String, CommandHandler>,
    event_handlers: HashMap<String, EventHandler>,
    on_shm_created: Option<ShmCreatedHandler>,
    on_shm_fd: Option<ShmFdHandler>,
}

impl ModuleBuilder {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            on_init: None,
            on_shutdown: None,
            command_handlers: HashMap::new(),
            event_handlers: HashMap::new(),
            on_shm_created: None,
            on_shm_fd: None,
        }
    }

    pub fn on_init<F>(mut self, f: F) -> Self
    where F: Fn(&ModuleContext, Value) -> Result<(), String> + Send + 'static
    {
        self.on_init = Some(Box::new(f));
        self
    }

    pub fn on_command<F>(mut self, action: &str, f: F) -> Self
    where F: Fn(&ModuleContext, &str, Value) -> Result<Value, String> + Send + 'static
    {
        self.command_handlers.insert(action.to_string(), Box::new(f));
        self
    }

    pub fn on_event<F>(mut self, pattern: &str, f: F) -> Self
    where F: Fn(&ModuleContext, &str, Value) + Send + 'static
    {
        self.event_handlers.insert(pattern.to_string(), Box::new(f));
        self
    }

    pub fn on_shutdown<F>(mut self, f: F) -> Self
    where F: Fn(&ModuleContext) + Send + 'static
    {
        self.on_shutdown = Some(Box::new(f));
        self
    }

    pub fn on_shm_created<F>(mut self, f: F) -> Self
    where F: Fn(&ModuleContext, &str, &mut [u8]) + Send + 'static
    {
        self.on_shm_created = Some(Box::new(f));
        self
    }

    pub fn on_shm_fd<F>(mut self, f: F) -> Self
    where F: Fn(&ModuleContext, &str, &[u8]) + Send + 'static
    {
        self.on_shm_fd = Some(Box::new(f));
        self
    }

    pub fn run(self) -> ! {
        let ctx = ModuleContext { name: self.name.clone() };
        let stdin = io::stdin();
        let reader = io::BufReader::new(stdin.lock());

        for line in reader.lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => {
                    if let Some(f) = &self.on_shutdown { f(&ctx); }
                    std::process::exit(0);
                }
            };

            if line.trim().is_empty() { continue; }

            let raw: Value = match serde_json::from_str(&line) {
                Ok(v) => v,
                Err(e) => {
                    ctx.log(LogLevel::Warn, &format!("failed to parse daemon cmd: {}", e));
                    continue;
                }
            };

            let cmd: DaemonCmd = match serde_json::from_value(raw.clone()) {
                Ok(c) => c,
                Err(e) => {
                    ctx.log(LogLevel::Warn, &format!("failed to parse daemon cmd: {}", e));
                    continue;
                }
            };

            match cmd {
                DaemonCmd::Init { config, .. } => {
                    if let Some(f) = &self.on_init {
                        match f(&ctx, config) {
                            Ok(()) => SdkWriter::write(&ModuleMsg::InitComplete),
                            Err(e) => {
                                SdkWriter::write(&ModuleMsg::Log {
                                    level: LogLevel::Error,
                                    message: format!("init failed: {}", e),
                                });
                                std::process::exit(1);
                            }
                        }
                    } else {
                        SdkWriter::write(&ModuleMsg::InitComplete);
                    }
                }

                DaemonCmd::Command { id, action, .. } => {
                    let payload: Value = {
                        let mut map = raw.as_object().cloned().unwrap_or_default();
                        for key in ["cmd", "id", "from", "action"] { map.remove(key); }
                        Value::Object(map)
                    };
                    SdkWriter::write(&ModuleMsg::Ack { id: id.clone() });

                    if let Some(handler) = self.command_handlers.get(&action) {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            handler(&ctx, &id, payload.clone())
                        }));
                        match result {
                            Ok(Ok(data)) => SdkWriter::write(&ModuleMsg::Response { id, data: Some(data) }),
                            Ok(Err(msg)) => SdkWriter::write(&ModuleMsg::Error {
                                id, code: "HANDLER_ERROR".to_string(), message: msg,
                            }),
                            Err(_) => SdkWriter::write(&ModuleMsg::Error {
                                id, code: "HANDLER_ERROR".to_string(),
                                message: "handler panicked".to_string(),
                            }),
                        }
                    } else {
                        SdkWriter::write(&ModuleMsg::Error {
                            id,
                            code: "UNKNOWN_ACTION".to_string(),
                            message: format!("unknown action: {}", action),
                        });
                    }
                }

                DaemonCmd::Event { topic, data, .. } => {
                    for (pattern, handler) in &self.event_handlers {
                        if topic_matches(pattern, &topic) {
                            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                handler(&ctx, &topic, data.clone());
                            }));
                            if result.is_err() {
                                ctx.log(LogLevel::Warn, &format!("event handler panicked for topic '{}'", topic));
                            }
                            break;
                        }
                    }
                }

                DaemonCmd::Heartbeat { .. } => {
                    // Silently ignore
                }

                DaemonCmd::ShmError { key, code, message } => {
                    ctx.log(LogLevel::Warn, &format!(
                        "shm error [key='{}']: {} - {}", key, code, message
                    ));
                }

                DaemonCmd::Shutdown { .. } => {
                    if let Some(f) = &self.on_shutdown { f(&ctx); }
                    std::process::exit(0);
                }

                DaemonCmd::ShmCreated { key, handle } => {
                    if let Some(f) = &self.on_shm_created {
                        match open_shm_rw(&handle) {
                            Ok((ptr, len, fd)) => {
                                let buf = unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, len) };
                                f(&ctx, &key, buf);
                                unsafe {
                                    libc::munmap(ptr, len);
                                    libc::close(fd);
                                }
                            }
                            Err(e) => {
                                ctx.log(LogLevel::Warn, &format!("shm_created: failed to open handle '{}': {}", handle, e));
                            }
                        }
                    }
                }

                DaemonCmd::ShmFd { key, handle } => {
                    if let Some(f) = &self.on_shm_fd {
                        match open_shm_ro(&handle) {
                            Ok((ptr, len, fd)) => {
                                let buf = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
                                f(&ctx, &key, buf);
                                unsafe {
                                    libc::munmap(ptr as *mut libc::c_void, len);
                                    libc::close(fd);
                                }
                            }
                            Err(e) => {
                                ctx.log(LogLevel::Warn, &format!("shm_fd: failed to open handle '{}': {}", handle, e));
                            }
                        }
                    }
                }
            }
        }

        if let Some(f) = &self.on_shutdown { f(&ctx); }
        std::process::exit(0);
    }
}

fn open_shm_rw(path: &str) -> Result<(*mut libc::c_void, usize, libc::c_int), String> {
    use std::os::unix::io::IntoRawFd;
    let file = std::fs::OpenOptions::new()
        .read(true).write(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len() as usize;
    if len == 0 { return Err("shm size is 0".to_string()); }
    let fd = file.into_raw_fd();
    let ptr = unsafe {
        libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED, fd, 0)
    };
    if ptr == libc::MAP_FAILED {
        unsafe { libc::close(fd); }
        return Err("mmap failed".to_string());
    }
    Ok((ptr, len, fd))
}

fn open_shm_ro(path: &str) -> Result<(*mut libc::c_void, usize, libc::c_int), String> {
    use std::os::unix::io::IntoRawFd;
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len() as usize;
    if len == 0 { return Err("shm size is 0".to_string()); }
    let fd = file.into_raw_fd();
    let ptr = unsafe {
        libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_SHARED, fd, 0)
    };
    if ptr == libc::MAP_FAILED {
        unsafe { libc::close(fd); }
        return Err("mmap failed".to_string());
    }
    Ok((ptr, len, fd))
}

fn topic_matches(pattern: &str, topic: &str) -> bool {
    let p: Vec<&str> = pattern.split('.').collect();
    let t: Vec<&str> = topic.split('.').collect();
    match_segs(&p, &t)
}

fn match_segs(p: &[&str], t: &[&str]) -> bool {
    match (p.first(), t.first()) {
        (None, None) => true,
        (Some(&"#"), _) => {
            if p.len() == 1 { return true; }
            for i in 0..=t.len() {
                if match_segs(&p[1..], &t[i..]) { return true; }
            }
            false
        }
        (Some(&"*"), Some(_)) => match_segs(&p[1..], &t[1..]),
        (Some(ps), Some(ts)) if ps == ts => match_segs(&p[1..], &t[1..]),
        _ => false,
    }
}
