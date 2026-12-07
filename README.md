# swmr_buffer

Lock-free, single-writer multi-reader shared state synchronization using recycled buffers

# Basic

## Benefits
- Lock free
- Recycled buffers

## Downsides
- Slow readers can block writers and cause publish to fail
- No dirty tracking so we don't know when data has actually changed 
  - i.e calling `try_publish` multiple times causes unnecessary syncs / copies
- Non-performant for large objects due to full object sync during every `try_publish` invocation

## Example
```rust
use std::fmt::Write;

struct Data {
    owned: String,
}

impl swmr_buffer::basic::SharedState for Data {
    fn sync_from(&mut self, source: &Self) {
        self.owned.clear();
        write!(&mut self.owned, "{}", source.owned).unwrap();
    }

    fn deep_clone(&self) -> Self {
        Data {
            owned: self.owned.clone(),
        }
    }
}

fn main() {
    let (mut writer, reader) = swmr_buffer::basic::create_with_initial::<Data>(
        Data {
            owned: "Hello".into(),
        },
        1,
    );
    assert_eq!(reader.read_guard().owned, "Hello");

    // Update without publish
    writer.write().owned.clear();
    write!(&mut writer.write().owned, "World").unwrap();
    assert_eq!(reader.read_guard().owned, "Hello");

    // Publish
    assert!(writer.try_publish());
    assert_eq!(reader.read_guard().owned, "World");
}
```

# Diff

## Benefits
- Lock free
- Recycled buffers
- Dirty tracking on `write` so we know when state has actually changed
- Keeps track of operations and forwards stale states with newer operations (similar to the left-right crate)

## Downsides
- Slow readers can block writers and cause publish to fail

## Example
```rust
use std::fmt::Write;

use swmr_buffer::diff::SharedState;

struct Data {
    owned: String,
}

enum DataOp {
    Replace { data: String },
}

impl SharedState<DataOp> for Data {
    fn process(&mut self, operation: &DataOp) -> bool {
        match operation {
            DataOp::Replace { data } => {
                self.owned.clear();
                write!(&mut self.owned, "{}", data).is_ok()
            }
        }
    }

    fn deep_clone(&self) -> Self {
        Data {
            owned: self.owned.clone(),
        }
    }
}

fn main() {
    let (mut writer, reader) = swmr_buffer::diff::create_with_initial::<Data, DataOp>(
        Data {
            owned: "Hello".into(),
        },
        1,
    );
    assert_eq!(reader.read_guard().owned, "Hello");

    // Update without publish
    assert!(writer.write(DataOp::Replace {
        data: "World".to_string(),
    }));
    assert_eq!(reader.read_guard().owned, "Hello");

    // Publish
    assert!(writer.try_publish().is_ok());
    assert_eq!(reader.read_guard().owned, "World");
}
```

# Roadmap

- [ ]  `add_buffer` API
  - Allows users to add a new buffer when `try_publish` fails (all reader's are busy)
- [ ] `evict_buffer` / `remove_buffer` API
  - Allows users to sync and remove an existing buffer for tasks that take a long time to finish reading
