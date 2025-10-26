#[derive(Clone, Debug)]
pub enum SyncError {
    ClientConfig,
    SyncStatus,
    SyncUpdate,
    Preprocess,
}