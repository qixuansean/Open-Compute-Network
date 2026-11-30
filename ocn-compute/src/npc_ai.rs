//! Deterministic NPC pathfinding workload (task kind 16).
//!
//! Input JSON: `{"width":w,"height":h,"grid":"..#..","agents":[{"start":[x,y],"goal":[x,y]}]}`
//! Output JSON: `{"distances":[n,...]}` where `-1` means unreachable.
//!
//! The result is deterministic, so the client can verify it independently with the same
//! BFS instead of trusting the server.

use std::collections::VecDeque;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::runtime::RuntimeError;
use crate::task::{ExecutionResult, TaskDescriptor, TaskStatus};

const MAX_DIMENSION: usize = 128;
const MAX_AGENTS: usize = 256;

#[derive(Debug, Deserialize)]
struct NpcRequest {
    width: usize,
    height: usize,
    grid: String,
    agents: Vec<Agent>,
}

#[derive(Debug, Deserialize)]
struct Agent {
    start: [usize; 2],
    goal: [usize; 2],
}

#[derive(Debug, Serialize)]
struct NpcResult {
    distances: Vec<i64>,
}

/// Validate and execute one NPC pathfinding batch.
pub fn execute(payload: &[u8]) -> Result<Vec<u8>, String> {
    let request: NpcRequest = serde_json::from_slice(payload)
        .map_err(|error| format!("invalid npc_ai payload: {error}"))?;
    if request.width == 0
        || request.height == 0
        || request.width > MAX_DIMENSION
        || request.height > MAX_DIMENSION
    {
        return Err(format!(
            "width and height must be in 1..={MAX_DIMENSION}"
        ));
    }
    let cells = request.width * request.height;
    if request.grid.len() != cells {
        return Err(format!(
            "grid has {} cells, expected {cells}",
            request.grid.len()
        ));
    }
    let grid = request.grid.as_bytes();
    if grid.iter().any(|cell| *cell != b'.' && *cell != b'#') {
        return Err("grid may only contain '.' and '#'".to_string());
    }
    if request.agents.len() > MAX_AGENTS {
        return Err(format!("at most {MAX_AGENTS} agents are supported"));
    }

    let mut distances = Vec::with_capacity(request.agents.len());
    for agent in &request.agents {
        for point in [agent.start, agent.goal] {
            if point[0] >= request.width || point[1] >= request.height {
                return Err(format!(
                    "agent point ({},{}) is outside {}x{}",
                    point[0], point[1], request.width, request.height
                ));
            }
        }
        distances.push(shortest_path(
            grid,
            request.width,
            request.height,
            agent.start,
            agent.goal,
        ));
    }

    serde_json::to_vec(&NpcResult { distances })
        .map_err(|error| format!("encode npc_ai result: {error}"))
}

fn shortest_path(
    grid: &[u8],
    width: usize,
    height: usize,
    start: [usize; 2],
    goal: [usize; 2],
) -> i64 {
    let index = |x: usize, y: usize| y * width + x;
    if grid[index(start[0], start[1])] == b'#' || grid[index(goal[0], goal[1])] == b'#' {
        return -1;
    }
    if start == goal {
        return 0;
    }

    let mut distance = vec![-1i32; width * height];
    let mut queue = VecDeque::new();
    distance[index(start[0], start[1])] = 0;
    queue.push_back(start);

    while let Some([x, y]) = queue.pop_front() {
        let current = distance[index(x, y)];
        let mut neighbours = Vec::with_capacity(4);
        if x > 0 {
            neighbours.push([x - 1, y]);
        }
        if x + 1 < width {
            neighbours.push([x + 1, y]);
        }
        if y > 0 {
            neighbours.push([x, y - 1]);
        }
        if y + 1 < height {
            neighbours.push([x, y + 1]);
        }
        for [next_x, next_y] in neighbours {
            if [next_x, next_y] == goal {
                return i64::from(current) + 1;
            }
            let next_index = index(next_x, next_y);
            if grid[next_index] != b'#' && distance[next_index] == -1 {
                distance[next_index] = current + 1;
                queue.push_back([next_x, next_y]);
            }
        }
    }
    -1
}

/// Execute a queued `NpcAi` descriptor and wrap the output in an `ExecutionResult`.
pub fn execute_task(task: &TaskDescriptor) -> Result<ExecutionResult, RuntimeError> {
    let start = Instant::now();
    let result = execute(&task.payload).map_err(RuntimeError::ExecutionFailed)?;
    let result_hash: [u8; 32] = Sha256::digest(&result).into();
    let execution_time_ms = (start.elapsed().as_millis() as u64).max(1);

    let output = ExecutionResult {
        task_id: task.task_id.clone(),
        node_id: "local".to_string(),
        result,
        result_hash,
        execution_time_ms,
        status: TaskStatus::Success,
        error_code: None,
    };
    output
        .validate()
        .map_err(|error| RuntimeError::ExecutionFailed(format!("result validation failed: {error:?}")))?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(json: &str) -> Vec<u8> {
        json.as_bytes().to_vec()
    }

    #[test]
    fn open_grid_shortest_path() {
        let result = execute(&payload(
            r#"{"width":3,"height":3,"grid":".........",
                "agents":[{"start":[0,0],"goal":[2,2]}]}"#,
        ))
        .expect("execute");
        let parsed: serde_json::Value = serde_json::from_slice(&result).expect("json");
        assert_eq!(parsed["distances"][0], 4);
    }

    #[test]
    fn walled_goal_is_unreachable() {
        let result = execute(&payload(
            r#"{"width":3,"height":3,"grid":"..#.#.#..",
                "agents":[{"start":[0,0],"goal":[2,2]}]}"#,
        ))
        .expect("execute");
        let parsed: serde_json::Value = serde_json::from_slice(&result).expect("json");
        assert_eq!(parsed["distances"][0], -1);
    }

    #[test]
    fn rejects_mismatched_grid() {
        let error = execute(&payload(
            r#"{"width":3,"height":3,"grid":"..","agents":[]}"#,
        ))
        .expect_err("must reject");
        assert!(error.contains("expected 9"));
    }

    #[test]
    fn rejects_out_of_bounds_agent() {
        let error = execute(&payload(
            r#"{"width":2,"height":2,"grid":"....","agents":[{"start":[0,0],"goal":[9,9]}]}"#,
        ))
        .expect_err("must reject");
        assert!(error.contains("outside"));
    }
}
