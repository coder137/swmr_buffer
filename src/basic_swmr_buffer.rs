use std::{
    collections::VecDeque,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use arc_swap::ArcSwap;

use crate::SharedState;

pub struct BasicSwmrBuffer;

impl BasicSwmrBuffer {
    pub fn create<T>(num_buffers: usize) -> (BasicSwmrBufferWriter<T>, BasicSwmrBufferReader<T>)
    where
        T: SharedState + Default,
    {
        Self::create_with_initial(T::default(), num_buffers)
    }

    pub fn create_with_initial<T>(
        initial: T,
        num_buffers: usize,
    ) -> (BasicSwmrBufferWriter<T>, BasicSwmrBufferReader<T>)
    where
        T: SharedState,
    {
        let buffers = (0..num_buffers.max(1))
            .map(|_i| Arc::new(initial.deep_clone()))
            .collect::<VecDeque<_>>();
        let shared = Arc::new(ArcSwap::new(Arc::new(initial.deep_clone())));

        let writer = BasicSwmrBufferWriter {
            authoritative: initial,
            shared: shared.clone(),
            buffers,
        };
        let reader = BasicSwmrBufferReader { shared };
        (writer, reader)
    }
}

pub struct BasicSwmrBufferWriter<T> {
    authoritative: T,
    shared: Arc<arc_swap::ArcSwap<T>>,
    buffers: VecDeque<Arc<T>>,
}

impl<T> Deref for BasicSwmrBufferWriter<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.authoritative
    }
}

impl<T> DerefMut for BasicSwmrBufferWriter<T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.authoritative
    }
}

impl<T> BasicSwmrBufferWriter<T>
where
    T: SharedState,
{
    pub fn create_reader(&self) -> BasicSwmrBufferReader<T> {
        BasicSwmrBufferReader {
            shared: self.shared.clone(),
        }
    }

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
            if let Some(m) = Arc::get_mut(&mut self.buffers[i]) {
                m.sync_with(&self.authoritative);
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
pub struct BasicSwmrBufferReader<T> {
    shared: Arc<arc_swap::ArcSwap<T>>,
}

impl<T> BasicSwmrBufferReader<T> {
    pub fn get_read_guard(&self) -> ReadGuard<T> {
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

        fn sync_with(&mut self, other: &Self) {
            *self = *other;
        }
    }

    #[test]
    fn test_shared_state() {
        let (mut writer, reader) = BasicSwmrBuffer::create::<usize>(1);

        {
            let _guard = reader.get_read_guard();
            let value = *_guard;
            assert_eq!(value, 0);
        }

        for i in 0..100 {
            {
                let inner = &mut *writer;
                *inner = i * 10 + 1;
                assert!(writer.try_publish());
            }

            {
                let _guard = reader.get_read_guard();
                let value = *_guard;
                assert_eq!(value, i * 10 + 1);
            }
        }
    }

    #[test]
    fn test_shared_state_publish_error() {
        let (mut writer, reader) = BasicSwmrBuffer::create::<usize>(1);

        let _guard1 = reader.get_read_guard();
        {
            let value1 = *_guard1;
            assert_eq!(value1, 0);
        }

        {
            let inner = &mut *writer;
            *inner = 10;
            assert!(writer.try_publish());
        }

        let _guard2 = reader.get_read_guard();
        {
            let value2 = *_guard2;
            assert_eq!(value2, 10);
        }

        {
            let inner = &mut *writer;
            *inner = 20;
            assert!(!writer.try_publish());
        }
    }
}
