use std::{collections::VecDeque, ops::Deref, sync::Arc};

use arc_swap::ArcSwap;

pub trait SharedState {
    /// Syncs `self` with `other`, ideally reusing allocated heap capacity.
    fn sync_from(&mut self, source: &Self);

    /// Creates an independent, deeply-cloned copy of the state.
    ///
    /// Must **not** share any internal mutable memory (e.g. no shared Arc/Rc).
    fn deep_clone(&self) -> Self;
}

pub fn create<T>(num_spare_states: usize) -> (Writer<T>, Reader<T>)
where
    T: SharedState + Default,
{
    create_with_initial(T::default(), num_spare_states)
}

pub fn create_with_initial<T>(initial: T, num_spare_states: usize) -> (Writer<T>, Reader<T>)
where
    T: SharedState,
{
    let writer = Writer::new(initial, num_spare_states);
    let reader = writer.subscribe();
    (writer, reader)
}

pub struct Writer<T> {
    authoritative_state: T,
    shared_state: Arc<arc_swap::ArcSwap<T>>,
    spare_states: VecDeque<Arc<T>>,
}

impl<T> Writer<T> {
    pub fn subscribe(&self) -> Reader<T> {
        Reader {
            shared_state: self.shared_state.clone(),
        }
    }

    pub fn read(&self) -> &T {
        &self.authoritative_state
    }

    pub fn write(&mut self) -> &mut T {
        &mut self.authoritative_state
    }
}

impl<T> Writer<T>
where
    T: SharedState,
{
    fn new(authoritative_state: T, num_spare_states: usize) -> Self {
        let spare_states = (0..num_spare_states.max(1))
            .map(|_i| Arc::new(authoritative_state.deep_clone()))
            .collect::<VecDeque<_>>();
        let shared_state = Arc::new(authoritative_state.deep_clone());
        let shared_state = Arc::new(ArcSwap::new(shared_state));
        Self {
            authoritative_state,
            shared_state,
            spare_states,
        }
    }

    #[must_use]
    pub fn try_publish(&mut self) -> bool {
        let state = match self.try_sync_state() {
            Some(state) => state,
            None => {
                return false;
            }
        };

        let previous_state = self.shared_state.swap(state);
        self.spare_states.push_back(previous_state);
        true
    }

    fn try_sync_state(&mut self) -> Option<Arc<T>> {
        for i in 0..self.spare_states.len() {
            if let Some(buf) = Arc::get_mut(&mut self.spare_states[i]) {
                buf.sync_from(&self.authoritative_state);
                return self.spare_states.remove(i);
            }
        }
        None
    }
}

pub struct ReadGuard<T>(arc_swap::Guard<Arc<T>>);

impl<T> Deref for ReadGuard<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Clone)]
pub struct Reader<T> {
    shared_state: Arc<arc_swap::ArcSwap<T>>,
}

impl<T> Reader<T> {
    pub fn read_guard(&self) -> ReadGuard<T> {
        ReadGuard(self.shared_state.load())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    impl SharedState for usize {
        fn deep_clone(&self) -> Self {
            *self
        }

        fn sync_from(&mut self, source: &Self) {
            *self = *source;
        }
    }

    #[test]
    fn test_shared_state() {
        let (mut writer, reader) = create::<usize>(1);

        {
            let _guard = reader.read_guard();
            let value = *_guard;
            assert_eq!(value, 0);
        }

        for i in 0..100 {
            {
                let inner = writer.write();
                *inner = i * 10 + 1;
                assert!(writer.try_publish());
            }

            {
                let _guard = reader.read_guard();
                let value = *_guard;
                assert_eq!(value, i * 10 + 1);
            }
        }
    }

    #[test]
    fn test_shared_state_publish_error() {
        let (mut writer, reader) = create::<usize>(1);

        let _guard1 = reader.read_guard();
        {
            let value1 = *_guard1;
            assert_eq!(value1, 0);
        }

        {
            let inner = writer.write();
            *inner = 10;
            assert!(writer.try_publish());
        }

        let _guard2 = reader.read_guard();
        {
            let value2 = *_guard2;
            assert_eq!(value2, 10);
        }

        {
            let inner = writer.write();
            *inner = 20;
            assert!(!writer.try_publish());
        }
    }
}
