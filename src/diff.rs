use std::{collections::VecDeque, ops::Deref, sync::Arc};

use thiserror::Error;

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

pub fn create<T, Op>(num_spare_states: usize) -> (Writer<T, Op>, Reader<T>)
where
    T: SharedState<Op> + Default,
{
    create_with_initial(T::default(), num_spare_states)
}

pub fn create_with_initial<T, Op>(initial: T, num_spare_states: usize) -> (Writer<T, Op>, Reader<T>)
where
    T: SharedState<Op>,
{
    let writer = Writer::new(
        EpochState {
            state: initial,
            epoch: 0,
        },
        num_spare_states,
    );
    let reader = writer.subscribe();
    (writer, reader)
}

type EpochType = usize;

struct EpochState<T> {
    pub state: T,
    pub epoch: EpochType,
}

#[derive(Error, Debug)]
pub enum WriterTryPublishError {
    #[error(
        "Failed to process an operation when synchronizing shared state from authorivative state. Check if operations are processed deterministically or if states are truly unique i.e contain owned datatypes."
    )]
    FailedSync,
    #[error("All available states are held by readers. No spare state is found.")]
    NoSpareState,
}

pub struct Writer<T, Op> {
    authoritative_state: EpochState<T>,
    operations: VecDeque<Op>,
    operation_base_epoch: EpochType,
    shared_state: Arc<arc_swap::ArcSwap<EpochState<T>>>,
    spare_states: VecDeque<Arc<EpochState<T>>>,
}

impl<T, Op> Writer<T, Op> {
    pub fn subscribe(&self) -> Reader<T> {
        Reader {
            shared_state: self.shared_state.clone(),
        }
    }

    pub fn read(&self) -> &T {
        &self.authoritative_state.state
    }

    fn clean_operations(&mut self) {
        let min_offset = self
            .spare_states
            .iter()
            .map(|state| state.epoch.wrapping_sub(self.operation_base_epoch))
            .min()
            .expect("Atleast one spare state must be present");

        self.operations.drain(..min_offset);
        self.operation_base_epoch = self.operation_base_epoch.wrapping_add(min_offset);
    }
}

impl<T, Op> Writer<T, Op>
where
    T: SharedState<Op>,
{
    fn new(authoritative_state: EpochState<T>, num_spare_states: usize) -> Self {
        let spare_states = (0..num_spare_states.max(1))
            .map(|_i| {
                Arc::new(EpochState {
                    state: authoritative_state.state.deep_clone(),
                    epoch: authoritative_state.epoch,
                })
            })
            .collect::<VecDeque<_>>();
        let shared_state = Arc::new(EpochState {
            state: authoritative_state.state.deep_clone(),
            epoch: authoritative_state.epoch,
        });
        let shared_state = Arc::new(arc_swap::ArcSwap::new(shared_state));
        let operation_base_epoch = authoritative_state.epoch;
        Self {
            authoritative_state,
            operations: VecDeque::default(),
            operation_base_epoch,
            shared_state,
            spare_states,
        }
    }

    pub fn write(&mut self, operation: Op) -> bool {
        let processed = self.authoritative_state.state.process(&operation);
        if processed {
            self.operations.push_back(operation);
            self.authoritative_state.epoch = self.authoritative_state.epoch.wrapping_add(1);
        }
        processed
    }

    #[must_use]
    pub fn try_publish(&mut self) -> Result<(), WriterTryPublishError> {
        if self.shared_state.load().epoch == self.authoritative_state.epoch {
            return Ok(());
        }

        let state = self.try_sync_state()?;

        let previous_buffer = self.shared_state.swap(state);
        self.spare_states.push_back(previous_buffer);
        self.clean_operations();
        Ok(())
    }

    fn try_sync_state(&mut self) -> Result<Arc<EpochState<T>>, WriterTryPublishError> {
        for i in 0..self.spare_states.len() {
            if let Some(spare_state) = Arc::get_mut(&mut self.spare_states[i]) {
                // Handles both situations where
                // default: self.authoritative_state.epoch > spare_state.epoch
                // wrapped: self.authoritative_state.epoch < spare_state.epoch
                let mut current_epoch = spare_state.epoch;
                while current_epoch != self.authoritative_state.epoch {
                    let operation_index = current_epoch.wrapping_sub(self.operation_base_epoch);
                    let op = &self.operations[operation_index];
                    let processed = spare_state.state.process(op);
                    if !processed {
                        spare_state.epoch = current_epoch - 1;
                        return Err(WriterTryPublishError::FailedSync);
                    }
                    current_epoch = current_epoch.wrapping_add(1);
                }

                spare_state.epoch = self.authoritative_state.epoch;
                return Ok(self.spare_states.remove(i).unwrap());
            }
        }
        Err(WriterTryPublishError::NoSpareState)
    }
}

pub struct ReadGuard<T>(arc_swap::Guard<Arc<EpochState<T>>>);

impl<T> Deref for ReadGuard<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0.state
    }
}

#[derive(Clone)]
pub struct Reader<T> {
    shared_state: Arc<arc_swap::ArcSwap<EpochState<T>>>,
}

impl<T> Reader<T> {
    pub fn read_guard(&self) -> ReadGuard<T> {
        ReadGuard(self.shared_state.load())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl<T> std::fmt::Debug for EpochState<T>
    where
        T: std::fmt::Debug,
    {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("EpochState")
                .field("state", &self.state)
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
                .field("authoritative_state", &self.authoritative_state)
                .field("operations", &self.operations)
                .field("operation_base_epoch", &self.operation_base_epoch)
                .field("shared_state", &self.shared_state)
                .field("spare_states", &self.spare_states)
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
                    writer.spare_states, writer.operations, writer.operation_base_epoch
                );
                writer.write(Operation::Add { num: 1 });
                writer.write(Operation::Sub { num: 1 });
                writer.write(Operation::Add { num: 1 });
                assert!(writer.try_publish().is_ok());
                println!(
                    "After: {:?} -> {:?} {}",
                    writer.spare_states, writer.operations, writer.operation_base_epoch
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
        assert!(writer.try_publish().is_ok());
    }

    #[test]
    fn test_no_publish() {
        let (mut writer, reader) = create_with_initial::<isize, Operation>(123, 1);

        writer.write(Operation::Add { num: 1 });
        assert!(writer.try_publish().is_ok());

        {
            assert_eq!(*reader.read_guard(), 124);
        }
        assert!(writer.try_publish().is_ok());
        assert!(writer.try_publish().is_ok());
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
            assert!(writer.try_publish().is_ok());
        }

        let _guard2 = reader.read_guard();
        {
            let value2 = *_guard2;
            assert_eq!(value2, 130);
        }

        {
            writer.write(Operation::Add { num: 10 });
            assert!(!writer.try_publish().is_ok());
        }
    }

    #[test]
    fn test_no_write() {
        let (mut writer, _reader) = create_with_initial::<isize, Operation>(123, 1);

        assert!(!writer.write(Operation::Simulate { ret: false }));
        assert!(writer.try_publish().is_ok());
    }

    #[test]
    fn test_write_epoch_overflow() {
        let mut writer = Writer::new(
            EpochState {
                state: 123,
                epoch: usize::MAX - 2,
            },
            2,
        );
        let reader = writer.subscribe();
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);

        //
        assert!(writer.write(Operation::Add { num: 4 }));
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);
        assert_eq!(*reader.read_guard(), 127);

        //
        assert!(writer.write(Operation::Add { num: 3 }));
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);
        assert_eq!(*reader.read_guard(), 130);

        //
        assert!(writer.write(Operation::Add { num: 2 }));
        assert!(writer.write(Operation::Add { num: 1 }));
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 133);
        assert_eq!(*reader.read_guard(), 133);

        //
        assert!(writer.write(Operation::Add { num: 1 }));
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 134);
        assert_eq!(*reader.read_guard(), 134);

        //
        assert!(writer.write(Operation::Simulate { ret: true }));
        assert!(writer.try_publish().is_ok());
        println!("Writer: {:#?}", writer);
        assert_eq!(*writer.read(), 134);
        assert_eq!(*reader.read_guard(), 134);
    }
}
