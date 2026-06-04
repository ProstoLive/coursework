//! LWW key-value хранилище

use std::collections::HashMap;
use crate::change::{ChangeWithId, Operation};

/// LWW key-value хранилище.
///
/// Для каждого ключа хранится (значение, timestamp последней записи).
pub struct State {
    store: HashMap<String, (String, u64)>,
}

impl State {
    pub fn new() -> Self {
        State { store: HashMap::new() }
    }

    /// Применяет срез изменений в порядке, в котором они переданы.
    /// Ожидается топологически отсортированный срез из `Dag::topo_sort()`.
    pub fn apply(&mut self, changes: &[ChangeWithId]) {
        for cwi in changes {
            let Ok(op) = serde_json::from_slice::<Operation>(&cwi.change.payload) else {
                continue; // пропуск некорректного payload
            };
            match op {
                Operation::Set { key, value, timestamp } => {
                    let entry = self.store.entry(key).or_insert_with(|| (String::new(), 0));
                    if timestamp >= entry.1 {
                        *entry = (value, timestamp);
                    }
                }
                Operation::Delete { key, timestamp } => {
                    if self.store.get(&key).is_some_and(|e| timestamp >= e.1) {
                        self.store.remove(&key);
                    }
                }
            }
        }
    }

    /// Получить значение по ключу
    pub fn get(&self, key: &str) -> Option<&str> {
        self.store.get(key).map(|(v, _)| v.as_str())
    }
    
    /// Получить всё хранилище целиком
    pub fn snapshot(&self) -> &HashMap<String, (String, u64)> {
        &self.store
    }
}
