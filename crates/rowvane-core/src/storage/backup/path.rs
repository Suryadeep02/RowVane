use super::*;
use std::cmp::Ordering;
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct BackupPath(String);
impl BackupPath {
    pub fn new(text: &str, limits: &BackupLimits) -> Result<Self> {
        if (text.len() as u64).saturating_mul(2).saturating_add(64) > limits.max_staged_bytes
            || text.len() > limits.max_path_bytes
            || text.split('/').count() > limits.max_depth
        {
            return Err(resource());
        }
        let bytes = text.as_bytes();
        if text.is_empty()
            || text.contains(['\\', '\0'])
            || text
                .split('/')
                .any(|p| p.is_empty() || p == "." || p == "..")
            || (bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':')
        {
            return Err(Error::new(
                "BACKUP_PATH_UNSAFE",
                "backup requires a normalized relative UTF8 path",
            ));
        }
        Ok(Self(text.to_owned()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn parent(&self) -> Option<&str> {
        self.0.rsplit_once('/').map(|(p, _)| p)
    }
    pub fn estimated_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>() + self.0.capacity()) as u64
    }
}
impl Ord for BackupPath {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.split('/').cmp(other.0.split('/'))
    }
}
impl PartialOrd for BackupPath {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn paths_preserve_unicode_and_refuse_aliases_and_resource_overruns() {
        let limits = BackupLimits::default();
        assert_eq!(BackupPath::new("雪/é", &limits).unwrap().as_str(), "雪/é");
        for p in [
            "", ".", "..", "/a", "a/", "a//b", "a/./b", "a/../b", "a\\b", "C:/x", "a/\0",
        ] {
            assert!(BackupPath::new(p, &limits).is_err(), "{p:?}");
        }
        assert!(
            BackupPath::new(
                "éé",
                &BackupLimits {
                    max_path_bytes: 3,
                    ..limits.clone()
                }
            )
            .is_err()
        );
        assert!(
            BackupPath::new(
                "a/b",
                &BackupLimits {
                    max_depth: 1,
                    ..limits
                }
            )
            .is_err()
        );
    }
}
