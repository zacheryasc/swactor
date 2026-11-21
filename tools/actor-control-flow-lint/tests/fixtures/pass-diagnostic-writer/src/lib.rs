pub mod trace {
    pub fn write_trace() {
        std::thread::park();
        #[cfg(feature = "second-park")]
        std::thread::park();
        #[cfg(feature = "closure")]
        {
            let nested = || std::thread::park();
            nested();
        }
        #[cfg(feature = "timed")]
        std::thread::park_timeout(std::time::Duration::from_millis(1));
    }

    #[cfg(feature = "neighbor")]
    pub fn neighbor() {
        std::thread::park();
    }
}
