#[derive(Clone, Debug)]
pub struct Limits {
    pub max_batch_ops: usize,
    pub max_rows_per_table: usize,
    pub max_total_rows: usize,
    pub max_tables: usize,
    pub max_views: usize,
    pub max_join_bucket: usize,
    pub max_work: u64,
    pub max_delta_rows: usize,
    pub max_groups: usize,
    pub max_state_bytes: u64,
    pub max_staged_bytes: u64,
    pub max_live_segment_bytes: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_batch_ops: 1_000,
            max_rows_per_table: 100_000,
            max_total_rows: 250_000,
            max_tables: 16,
            max_views: 16,
            max_join_bucket: 25_000,
            max_work: 2_000_000,
            max_delta_rows: 250_000,
            max_groups: 100_000,
            max_state_bytes: 256 * 1_048_576,
            max_staged_bytes: 256 * 1_048_576,
            max_live_segment_bytes: 4 * 1_073_741_824,
        }
    }
}
impl Limits {
    pub(crate) fn recovery(&self) -> Self {
        Self {
            max_batch_ops: usize::MAX,
            max_rows_per_table: usize::MAX,
            max_total_rows: usize::MAX,
            max_tables: usize::MAX,
            max_views: usize::MAX,
            max_join_bucket: usize::MAX,
            max_work: u64::MAX,
            max_delta_rows: usize::MAX,
            max_groups: usize::MAX,
            max_state_bytes: self.max_state_bytes,
            max_staged_bytes: self.max_staged_bytes,
            max_live_segment_bytes: self.max_live_segment_bytes,
        }
    }
}
