use std::io::{self, Write};
use std::sync::{Mutex, Once};
use std::time::Duration;

static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct LogWriter;

impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOG.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn init() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_env_filter("flow_backend::execution::remote=info")
            .with_writer(|| LogWriter)
            .init();
    });
}

pub async fn wait(agent_id: &str) {
    let marker = format!("agent session registered agent_id={agent_id} ");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if String::from_utf8_lossy(&LOG.lock().unwrap()).contains(&marker) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "agent {agent_id} did not register with the master:\n{}",
            String::from_utf8_lossy(&LOG.lock().unwrap())
        )
    });
}
