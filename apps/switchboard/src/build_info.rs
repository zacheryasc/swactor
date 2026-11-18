pub const COMMIT: &str = env!("SWITCHBOARD_GIT_COMMIT");
pub const DIRTY: bool = env!("SWITCHBOARD_GIT_DIRTY").as_bytes()[0] == b'1';
pub const VERSION: &str = env!("SWITCHBOARD_VERSION");
