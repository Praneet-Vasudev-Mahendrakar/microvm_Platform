use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::Mutex as AsyncMutex;

#[derive(Default)]
pub struct LifecycleLocks {
    locks: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
}

impl LifecycleLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, vm_id: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.locks.lock().expect("lifecycle lock registry poisoned");

        locks.retain(|_, weak| weak.strong_count() > 0);

        if let Some(lock) = locks.get(vm_id).and_then(Weak::upgrade) {
            return lock;
        }

        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(vm_id.to_string(), Arc::downgrade(&lock));

        lock
    }
}
