use std::{collections::VecDeque, ops::Deref, sync::Arc};

pub trait SharedState<Op> {
    /// Process an operation on state
    ///
    /// # Returns
    ///
    /// `true`  - The state was changed after operation was processed
    ///
    /// `false` - The state was unchanged after operation was processed
    fn process(&mut self, operation: &Op) -> bool;

    /// Creates an independent, deeply-cloned copy of the state.
    ///
    /// Must **not** share any internal mutable memory (e.g. no shared Arc/Rc).
    fn deep_clone(&self) -> Self;
}

pub fn create<T, Op>(num_buffers: usize) -> (Writer<T, Op>, Reader<T>)
where
    T: SharedState<Op> + Default,
{
    create_with_initial(T::default(), num_buffers)
}

pub fn create_with_initial<T, Op>(initial: T, num_buffers: usize) -> (Writer<T, Op>, Reader<T>)
where
    T: SharedState<Op>,
{
    let writer = Writer::new(
        EpochData {
            data: initial,
            epoch: 0,
        },
        num_buffers,
    );
    let reader = writer.subscribe();
    (writer, reader)
}

type EpochType = usize;

struct EpochData<T> {
    pub data: T,
    pub epoch: EpochType,
}

pub struct Writer<T, Op> {
    authoritative: EpochData<T>,
    operations: VecDeque<Op>,
    operation_base_epoch: EpochType,
    shared: Arc<arc_swap::ArcSwap<EpochData<T>>>,
    buffers: VecDeque<Arc<EpochData<T>>>,
}

impl<T, Op> Writer<T, Op> {
    pub fn subscribe(&self) -> Reader<T> {
        Reader {
            shared: self.shared.clone(),
        }
    }

    pub fn read(&self) -> &T {
        &self.authoritative.data
    }

    fn clean_operations(&mut self) {
        let min_offset = self
            .buffers
            .iter()
            .map(|buffer| buffer.epoch.wrapping_sub(self.operation_base_epoch))
            .min()
            .expect("Atleast one spare buffer must be present");

        self.operations.drain(..min_offset);
        self.operation_base_epoch = self.operation_base_epoch.wrapping_add(min_offset);
    }
}

impl<T, Op> Writer<T, Op>
where
    T: SharedState<Op>,
{
    fn new(authoritative: EpochData<T>, num_buffers: usize) -> Self {
        let buffers = (0..num_buffers.max(1))
            .map(|_i| {
                Arc::new(EpochData {
                    data: authoritative.data.deep_clone(),
                    epoch: authoritative.epoch,
                })
            })
            .collect::<VecDeque<_>>();
        let shared = Arc::new(EpochData {
            data: authoritative.data.deep_clone(),
            epoch: authoritative.epoch,
        });
        let shared = Arc::new(arc_swap::ArcSwap::new(shared));
        let operation_base_epoch = authoritative.epoch;
        Self {
            authoritative,
            operations: VecDeque::default(),
            operation_base_epoch,
            shared,
            buffers,
        }
    }

    pub fn write(&mut self, operation: Op) -> bool {
        let processed = self.authoritative.data.process(&operation);
        if processed {
            self.operations.push_back(operation);
            self.authoritative.epoch = self.authoritative.epoch.wrapping_add(1);
        }
        processed
    }

    #[must_use]
    pub fn try_publish(&mut self) -> bool {
        if self.shared.load().epoch == self.authoritative.epoch {
            return true;
        }

        let buffer = match self.try_sync_buffer() {
            Some(buffer) => buffer,
            None => {
                return false;
            }
        };

        let previous_buffer = self.shared.swap(buffer);
        self.buffers.push_back(previous_buffer);
        self.clean_operations();
        true
    }

    fn try_sync_buffer(&mut self) -> Option<Arc<EpochData<T>>> {
        for i in 0..self.buffers.len() {
            if let Some(buffer_data) = Arc::get_mut(&mut self.buffers[i]) {
                // Handles both situations where
                // default: self.authoritative.epoch > buffer_data.epoch
                // wrapped: self.authoritative.epoch < buffer_data.epoch
                let mut current_epoch = buffer_data.epoch;
                while current_epoch != self.authoritative.epoch {
                    let operation_index = current_epoch.wrapping_sub(self.operation_base_epoch);
                    let op = &self.operations[operation_index];
                    let _ignore = buffer_data.data.process(op);
                    current_epoch = current_epoch.wrapping_add(1);
                }

                buffer_data.epoch = self.authoritative.epoch;
                return self.buffers.remove(i);
            }
        }
        None
    }
}

pub struct ReadGuard<T>(arc_swap::Guard<Arc<EpochData<T>>>);

impl<T> Deref for ReadGuard<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0.data
    }
}

#[derive(Clone)]
pub struct Reader<T> {
    shared: Arc<arc_swap::ArcSwap<EpochData<T>>>,
}

impl<T> Reader<T> {
    pub fn read_guard(&self) -> ReadGuard<T> {
        ReadGuard(self.shared.load())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl<T> std::fmt::Debug for EpochData<T>
    where
        T: std::fmt::Debug,
    {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("EpochData")
                .field("data", &self.data)
                .field("epoch", &self.epoch)
                .finish()
        }
    }

    impl<T, Op> std::fmt::Debug for Writer<T, Op>
    where
        T: std::fmt::Debug,
        Op: std::fmt::Debug,
    {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Writer")
                .field("authoritative", &self.authoritative)
                .field("operations", &self.operations)
                .field("operation_base_epoch", &self.operation_base_epoch)
                .field("shared", &self.shared)
                .field("buffers", &self.buffers)
                .finish()
        }
    }

    #[derive(Debug)]
    enum Operation {
        Add { num: usize },
        Sub { num: usize },
        Simulate { ret: bool },
    }

    impl SharedState<Operation> for isize {
        fn process(&mut self, operation: &Operation) -> bool {
            match operation {
                Operation::Add { num } => {
                    *self += *num as isize;
                    true
                }
                Operation::Sub { num } => {
                    *self -= *num as isize;
                    true
                }
                Operation::Simulate { ret } => *ret,
            }
        }

        fn deep_clone(&self) -> Self {
            *self
        }
    }

    #[test]
    fn test_shared_state() {
        let (mut writer, reader) = create::<isize, Operation>(1);

        {
            let _guard = reader.read_guard();
            let value = *_guard;
            assert_eq!(value, 0);
        }

        for i in 0..100 {
            {
                println!(
                    "Before: {:?} -> {:?} {}",
                    writer.buffers, writer.operations, writer.operation_base_epoch
                );
                writer.write(Operation::Add { num: 1 });
                writer.write(Operation::Sub { num: 1 });
                writer.write(Operation::Add { num: 1 });
                assert!(writer.try_publish());
                println!(
                    "After: {:?} -> {:?} {}",
                    writer.buffers, writer.operations, writer.operation_base_epoch
                );
                println!("----------------------");
            }

            {
                let _guard = reader.read_guard();
                let value = *_guard;
                assert_eq!(value, i + 1);
            }
        }
    }

    #[test]
    fn test_publish_no_op() {
        let (mut writer, _reader) = create_with_initial::<isize, Operation>(123, 1);
        assert!(writer.try_publish());
    }

    #[test]
    fn test_no_publish() {
        let (mut writer, reader) = create_with_initial::<isize, Operation>(123, 1);

        writer.write(Operation::Add { num: 1 });
        assert!(writer.try_publish());

        {
            assert_eq!(*reader.read_guard(), 124);
        }
        assert!(writer.try_publish());
        assert!(writer.try_publish());
    }

    #[test]
    fn test_publish_error() {
        let (mut writer, reader) = create_with_initial::<isize, Operation>(123, 1);

        let _guard1 = reader.read_guard();
        {
            let value1 = *_guard1;
            assert_eq!(value1, 123);
        }

        {
            writer.write(Operation::Add { num: 7 });
            assert!(writer.try_publish());
        }

        let _guard2 = reader.read_guard();
        {
            let value2 = *_guard2;
            assert_eq!(value2, 130);
        }

        {
            writer.write(Operation::Add { num: 10 });
            assert!(!writer.try_publish());
        }
    }

    #[test]
    fn test_no_write() {
        let (mut writer, _reader) = create_with_initial::<isize, Operation>(123, 1);

        assert!(!writer.write(Operation::Simulate { ret: false }));
        assert!(writer.try_publish());
    }

    #[test]
    fn test_write_epoch_overflow() {
        let mut writer = Writer::new(
            EpochData {
                data: 123,
                epoch: usize::MAX - 2,
            },
            2,
        );
        let reader = writer.subscribe();
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);

        //
        assert!(writer.write(Operation::Add { num: 4 }));
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);
        assert_eq!(*reader.read_guard(), 127);

        //
        assert!(writer.write(Operation::Add { num: 3 }));
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);
        assert_eq!(*reader.read_guard(), 130);

        //
        assert!(writer.write(Operation::Add { num: 2 }));
        assert!(writer.write(Operation::Add { num: 1 }));
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 133);
        assert_eq!(*reader.read_guard(), 133);

        //
        assert!(writer.write(Operation::Add { num: 1 }));
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 134);
        assert_eq!(*reader.read_guard(), 134);

        //
        assert!(writer.write(Operation::Simulate { ret: true }));
        assert!(writer.try_publish());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 134);
        assert_eq!(*reader.read_guard(), 134);
    }
}
