# swmr_buffer

Lock-free, single-writer multi-reader shared state synchronization using recycled buffers

# Basic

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

# Roadmap

- [x] Basic
- [ ] Diff
