use super::{
    Manifest, load_progress,
    progress::{Progress, ProgressFile},
    series::{self, Segment, SegmentState, SeriesProgress},
};
use rowvane_core::{Result, durable::Id};

pub(super) enum Cursor {
    File(Progress),
    Series(SeriesProgress),
}

pub(super) enum Opening {
    File { new: bool },
    Series { state: SegmentState, fresh: bool },
}

impl Cursor {
    pub(super) fn open(
        manifest: &Manifest,
        segment: Option<&Segment>,
        file: Option<&ProgressFile>,
        instance: Id,
        authority: Option<Id>,
    ) -> Result<(Self, Opening)> {
        if let Some(segment) = segment {
            let binding = series::binding(manifest, instance, authority)?;
            let existing = file.map(ProgressFile::load_series).transpose()?.flatten();
            let fresh = existing.is_none();
            let mut progress = existing.unwrap_or_else(|| SeriesProgress::new(binding.clone()));
            let state = progress.select(&binding, segment)?;
            Ok((Self::Series(progress), Opening::Series { state, fresh }))
        } else {
            let (progress, new) = load_progress(manifest, file, instance, authority)?;
            Ok((Self::File(progress), Opening::File { new }))
        }
    }

    pub(super) fn progress(&self) -> &Progress {
        match self {
            Self::File(progress) => progress,
            Self::Series(series) => &series.cursor,
        }
    }

    pub(super) fn progress_mut(&mut self) -> &mut Progress {
        match self {
            Self::File(progress) => progress,
            Self::Series(series) => &mut series.cursor,
        }
    }

    pub(super) fn has_completed_segment(&self) -> bool {
        matches!(self, Self::Series(series) if series.has_completed())
    }

    pub(super) fn save(&self, file: &ProgressFile) -> Result<()> {
        match self {
            Self::File(progress) => file.save(progress),
            Self::Series(series) => file.save_series(series),
        }
    }

    pub(super) fn finish(mut self, file: &ProgressFile) -> Result<Progress> {
        match &mut self {
            Self::File(_) => (),
            Self::Series(series) => {
                series.finish()?;
                file.save_series(series)?;
            }
        }
        Ok(self.into_progress())
    }

    pub(super) fn into_progress(self) -> Progress {
        match self {
            Self::File(progress) => progress,
            Self::Series(series) => series.cursor,
        }
    }
}
