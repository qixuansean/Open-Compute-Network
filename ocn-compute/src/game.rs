use crate::npc_ai;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Where a plan came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GameSource {
    Remote,
    Local,
}

/// Result wrapper with the mandatory fallback information.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GamePlan {
    pub result: Vec<u8>,
    pub source: GameSource,
    pub fallback_reason: Option<String>,
    pub elapsed_ms: u128,
}

/// A remote NPC planner, implemented by whatever transport the game already uses.
#[async_trait]
pub trait RemoteNpcPlanner: Send + Sync {
    async fn plan(&self, payload: &[u8]) -> Result<Vec<u8>, String>;
}

/// Local-only planner, always available.
pub struct LocalNpcPlanner;

#[async_trait]
impl RemoteNpcPlanner for LocalNpcPlanner {
    async fn plan(&self, payload: &[u8]) -> Result<Vec<u8>, String> {
        npc_ai::execute(payload)
    }
}

/// Game-facing SDK: try the remote planner inside a deadline, verify the result, and fall
/// back to local execution on any failure. A game must never stall because OCN is absent.
pub struct GameSdk {
    pub timeout: Duration,
    pub verify: bool,
}

impl Default for GameSdk {
    fn default() -> Self {
        Self {
            timeout: Duration::from_millis(250),
            verify: true,
        }
    }
}

impl GameSdk {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            verify: true,
        }
    }

    pub async fn plan(
        &self,
        payload: &[u8],
        remote: Option<&(dyn RemoteNpcPlanner)>,
    ) -> GamePlan {        let start = std::time::Instant::now();
        if let Some(remote) = remote {
            match tokio::time::timeout(self.timeout, remote.plan(payload)).await {
                Ok(Ok(result)) => {
                    if !self.verify || npc_ai::verify(payload, &result).is_ok() {
                        return GamePlan {
                            result,
                            source: GameSource::Remote,
                            fallback_reason: None,
                            elapsed_ms: start.elapsed().as_millis(),
                        };
                    }
                    return self.local(payload, start, "remote result failed verification");
                }
                Ok(Err(error)) => return self.local(payload, start, &error),
                Err(_) => {
                    return self.local(
                        payload,
                        start,
                        &format!("remote deadline exceeded ({} ms)", self.timeout.as_millis()),
                    )
                }
            }
        }
        self.local(payload, start, "no remote planner")
    }

    /// Explicit local fallback, for callers whose connection attempt failed before a
    /// remote planner could be constructed.
    pub fn local_only(&self, payload: &[u8], reason: &str) -> GamePlan {
        self.local(payload, std::time::Instant::now(), reason)
    }

    fn local(&self, payload: &[u8], start: std::time::Instant, reason: &str) -> GamePlan {        match npc_ai::execute(payload) {
            Ok(result) => GamePlan {
                result,
                source: GameSource::Local,
                fallback_reason: Some(reason.to_string()),
                elapsed_ms: start.elapsed().as_millis(),
            },
            Err(error) => GamePlan {
                result: Vec::new(),
                source: GameSource::Local,
                fallback_reason: Some(format!("{reason}; local failed: {error}")),
                elapsed_ms: start.elapsed().as_millis(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload() -> Vec<u8> {
        br#"{"width":3,"height":3,"grid":".........","agents":[{"start":[0,0],"goal":[2,2]},{"start":[2,2],"goal":[0,0]}]}"#.to_vec()
    }

    struct FakeRemote {
        fail: bool,
        corrupt: bool,
    }

    #[async_trait]
    impl RemoteNpcPlanner for FakeRemote {
        async fn plan(&self, payload: &[u8]) -> Result<Vec<u8>, String> {
            if self.fail {
                return Err("node offline".into());
            }
            if self.corrupt {
                return Ok(b"garbage".to_vec());
            }
            npc_ai::execute(payload)
        }
    }

    #[tokio::test]
    async fn no_remote_uses_local() {
        let plan = GameSdk::default().plan(&payload(), None).await;
        assert_eq!(plan.source, GameSource::Local);
        assert!(plan.fallback_reason.is_some());
    }

    #[tokio::test]
    async fn remote_result_is_verified() {
        let remote = FakeRemote {
            fail: false,
            corrupt: true,
        };
        let plan = GameSdk::default().plan(&payload(), Some(&remote)).await;
        assert_eq!(plan.source, GameSource::Local);
        assert!(plan
            .fallback_reason
            .as_deref()
            .unwrap_or_default()
            .contains("verification"));
    }

    #[tokio::test]
    async fn remote_failure_does_not_break_the_game() {
        let remote = FakeRemote {
            fail: true,
            corrupt: false,
        };
        let plan = GameSdk::default().plan(&payload(), Some(&remote)).await;
        assert_eq!(plan.source, GameSource::Local);
        let expected = npc_ai::execute(&payload()).expect("local");
        assert_eq!(plan.result, expected);
    }
}
