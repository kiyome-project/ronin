//! A state as a whole, and writes of what only a Raft snapshot keeps.

use std::sync::Arc;
use std::time::Duration;

use ronin_server::commit::{VarOp, Write};
use ronin_state::{Snapshot, Table};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::secret::SecretBytes;
use ronin_structs::variable::{Items, Variable, VariableLock};

/// All of a state: its index, its tables' indexes, its data, and the
/// variables and the signing key again, as `Debug` hides what they hold.
pub type Whole = (
    u64,
    Vec<(Table, u64)>,
    String,
    Vec<Arc<Variable>>,
    Option<SecretBytes>,
);

pub fn whole(state: &Snapshot) -> Whole {
    (
        state.index(),
        state.table_indexes().collect(),
        format!("{:?}", ***state),
        state.variables(None, "").cloned().collect(),
        state.signing_key().cloned(),
    )
}

#[allow(dead_code)] // not used by every binary that takes this module
pub fn autopilot_write(max_trailing_logs: u64) -> Write {
    Write::AutopilotConfig {
        config: Box::new(AutopilotConfig {
            max_trailing_logs,
            ..Default::default()
        }),
        cas: None,
    }
}

/// Sets the variable `path`, or acquires a lock on it.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn variable_write(path: &str, acquire: bool) -> Write {
    let lock = VariableLock {
        id: "lock".into(),
        ttl: Duration::from_millis(12_500),
        lock_delay: Duration::from_secs(15),
    };
    Write::SetVariable {
        namespace: "default".into(),
        path: path.into(),
        items: Items([("key".to_owned(), "value".to_owned())].into()),
        cas: None,
        op: if acquire {
            VarOp::Acquire(lock)
        } else {
            VarOp::Set { lock: None }
        },
    }
}
