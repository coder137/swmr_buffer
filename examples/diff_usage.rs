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
