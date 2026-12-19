//! Serialize ownership changes with command routing. A local decision keeps
//! the same guard through validation and commit, including on the Agent.
mod local;
pub use local::{cancel, node_event, LocalCommand, ValueTarget};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::future::Future;
use tokio::sync::{Mutex, MutexGuard};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentRunCommand {
    Cancel,
    Signal {
        node_id: String,
        payload: Value,
        expected_dispatch: Option<String>,
        #[serde(default)]
        invocation: bool,
    },
    Adjudicate {
        node_id: String,
        operation_id: String,
        reason: String,
        output: Value,
        decision: String,
    },
}

impl AgentRunCommand {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Signal { .. } => "signal",
            Self::Adjudicate { .. } => "adjudicate",
        }
    }

    /// Keep the existing receipt keys and wire fingerprints across upgrades.
    pub fn identity(&self, run_id: &str) -> (String, Value) {
        let request = match self {
            Self::Cancel => json!({"run_id":run_id}),
            Self::Signal {
                node_id,
                payload,
                expected_dispatch,
                ..
            } => {
                let mut request = json!({"run_id":run_id,"node_id":node_id,"payload":payload});
                if let Some(dispatch) = expected_dispatch {
                    request["expected_dispatch"] = json!(dispatch);
                }
                request
            }
            Self::Adjudicate {
                node_id,
                operation_id,
                reason,
                output,
                decision,
            } => {
                json!({"run_id":run_id,"node_id":node_id,"operation_id":operation_id,"reason":reason,"output":output,"decision":decision})
            }
        };
        (format!("run.{}:{run_id}", self.kind()), request)
    }
}

#[derive(Default)]
pub struct RunCommandService(Mutex<()>);

pub enum Route<'a, R> {
    Accepted(R),
    Local(MutexGuard<'a, ()>),
}

impl RunCommandService {
    pub async fn lock(&self) -> MutexGuard<'_, ()> {
        self.0.lock().await
    }

    /// Futures are lazy. Neither port may observe ownership before the guard.
    /// Business invocations defer deduplication to their own validated path.
    pub async fn route<R, E>(
        &self,
        previous: Option<impl Future<Output = Result<Option<R>, E>>>,
        delegate: impl Future<Output = Result<Option<R>, E>>,
    ) -> Result<Route<'_, R>, E> {
        let guard = self.lock().await;
        if let Some(previous) = previous {
            if let Some(receipt) = previous.await? {
                return Ok(Route::Accepted(receipt));
            }
        }
        Ok(match delegate.await? {
            Some(receipt) => Route::Accepted(receipt),
            None => Route::Local(guard),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn duplicate_skips_dispatch_and_local_keeps_ownership() {
        let service = RunCommandService::default();
        let hit = service
            .route(Some(async { Ok::<_, ()>(Some(7)) }), async {
                panic!("redelivered")
            })
            .await
            .unwrap();
        assert!(matches!(hit, Route::Accepted(7)));
        let local = service
            .route(Some(async { Ok::<_, ()>(None::<u8>) }), async { Ok(None) })
            .await
            .unwrap();
        assert!(matches!(local, Route::Local(_)));
        assert!(service.0.try_lock().is_err());
        drop(local);
        assert!(service.0.try_lock().is_ok());
    }
}
