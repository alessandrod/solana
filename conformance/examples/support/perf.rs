use std::{
    env,
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::PathBuf,
};

/// Synchronize grouped external perf counters with prepared execution batches.
pub struct PerfControl {
    control: File,
    ack: File,
}

impl PerfControl {
    pub fn from_env() -> Option<Self> {
        let directory = PathBuf::from(env::var_os("SVM_PERF_CONTROL_DIR")?);
        Some(Self {
            control: OpenOptions::new()
                .write(true)
                .open(directory.join("control"))
                .expect("open perf control FIFO"),
            ack: File::open(directory.join("ack")).expect("open perf acknowledgment FIFO"),
        })
    }

    pub fn enable(&mut self) {
        self.command(b"enable\n");
    }

    pub fn disable(&mut self) {
        self.command(b"disable\n");
    }

    fn command(&mut self, command: &[u8]) {
        self.control.write_all(command).expect("send perf command");
        let mut ack = [0; 5];
        self.ack
            .read_exact(&mut ack)
            .expect("read perf acknowledgment");
        assert_eq!(&ack, b"ack\n\0");
    }
}
