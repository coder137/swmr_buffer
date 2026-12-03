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

pub fn create<T>(num_buffers: usize) -> (Writer<T>, Reader<T>)
where
    T: SharedState + Default,
{
    create_with_initial(T::default(), num_buffers)
}

pub fn create_with_initial<T>(initial: T, num_buffers: usize) -> (Writer<T>, Reader<T>)
where
    T: SharedState,
{
    let writer = Writer::new(initial, num_buffers);
    let reader = writer.subscribe();
    (writer, reader)
}

pub struct Writer<T> {
    authoritative: T,
    shared: Arc<arc_swap::ArcSwap<T>>,
    buffers: VecDeque<Arc<T>>,
}

impl<T> Writer<T> {
    pub fn subscribe(&self) -> Reader<T> {
        Reader {
            shared: self.shared.clone(),
        }
    }

    pub fn read(&self) -> &T {
        &self.authoritative
    }

    pub fn write(&mut self) -> &mut T {
        &mut self.authoritative
    }
}

impl<T> Writer<T>
where
    T: SharedState,
{
    fn new(authoritative: T, num_buffers: usize) -> Self {
        let buffers = (0..num_buffers.max(1))
            .map(|_i| Arc::new(authoritative.deep_clone()))
            .collect::<VecDeque<_>>();
        let shared = Arc::new(authoritative.deep_clone());
        let shared = Arc::new(ArcSwap::new(shared));
        Self {
            authoritative,
            shared,
            buffers,
        }
    }

    #[must_use]
    pub fn try_publish(&mut self) -> bool {
        let buffer = match self.try_sync_buffer() {
            Some(buffer) => buffer,
            None => {
                return false;
            }
        };

        let previous_buffer = self.shared.swap(buffer);
        self.buffers.push_back(previous_buffer);
        true
    }

    fn try_sync_buffer(&mut self) -> Option<Arc<T>> {
        for i in 0..self.buffers.len() {
            if let Some(buf) = Arc::get_mut(&mut self.buffers[i]) {
                buf.sync_from(&self.authoritative);
                return self.buffers.remove(i);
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
    shared: Arc<arc_swap::ArcSwap<T>>,
}

impl<T> Reader<T> {
    pub fn read_guard(&self) -> ReadGuard<T> {
        ReadGuard(self.shared.load())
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
