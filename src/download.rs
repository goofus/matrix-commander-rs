//
// https://github.com/8go/matrix-commander-rs
// download.rs
//

//! Module that bundles code to save received media files while listening,
//! i.e. the options '--download-media' and '--download-media-name'.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use matrix_sdk::{
    media::{MediaFormat, MediaRequestParameters},
    ruma::events::{
        room::{
            message::{MessageType, RoomMessageEventContent},
            MediaSource,
        },
        OriginalSyncMessageLikeEvent,
    },
    Client,
};
use tracing::{debug, error, warn};

/// Declare the items used from main.rs
use crate::{DownloadMediaName, Error};

/// Characters that are, besides alphanumerical ones, allowed in a 'clean' file name.
/// Same as in the Python version.
const CLEAN_CHARS: &str = "._- ~$";

/// What happened to the media file of a message.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DownloadOutcome {
    /// Downloading is turned off, or the message has no media file.
    NotApplicable,
    Saved(PathBuf),
    Failed,
}

/// Saves the media files of received messages in a directory.
/// Clones share the failure counter.
#[derive(Clone, Debug)]
pub(crate) struct MediaDownloader {
    /// None: do not download
    dir: Option<PathBuf>,
    naming: DownloadMediaName,
    failures: Arc<AtomicU32>,
}

impl MediaDownloader {
    pub(crate) fn new(dir: Option<PathBuf>, naming: DownloadMediaName) -> Self {
        Self {
            dir,
            naming,
            failures: Arc::default(),
        }
    }

    /// Error if at least one download has failed so far.
    pub(crate) fn result(&self) -> Result<(), Error> {
        match self.failures.load(Ordering::Relaxed) {
            0 => Ok(()),
            _ => Err(Error::MediaDownloadFailed),
        }
    }

    /// Download, decrypt if necessary, and save the media file of the message, if it has one.
    /// Failures are logged and counted, they must not stop the listening.
    pub(crate) async fn download(
        &self,
        client: &Client,
        ev: &OriginalSyncMessageLikeEvent<RoomMessageEventContent>,
    ) -> DownloadOutcome {
        let Some(dir) = &self.dir else {
            return DownloadOutcome::NotApplicable;
        };
        let Some((source, source_name)) = media_of(&ev.content.msgtype) else {
            return DownloadOutcome::NotApplicable;
        };
        match self
            .fetch_and_save(client, ev, dir, source, source_name)
            .await
        {
            Ok(path) => {
                debug!("Media of event {:?} saved to {:?}.", ev.event_id, path);
                DownloadOutcome::Saved(path)
            }
            Err(e) => {
                error!(
                    "Downloading media file {:?} of event {:?} failed. Error returned is {}",
                    source_name, ev.event_id, e
                );
                self.failures.fetch_add(1, Ordering::Relaxed);
                DownloadOutcome::Failed
            }
        }
    }

    async fn fetch_and_save(
        &self,
        client: &Client,
        ev: &OriginalSyncMessageLikeEvent<RoomMessageEventContent>,
        dir: &Path,
        source: &MediaSource,
        source_name: &str,
    ) -> Result<PathBuf, Error> {
        // derive the name first, no need to download if the name is not acceptable
        let name = media_file_name(self.naming, source_name, ev.event_id.as_str())?;
        let request = MediaRequestParameters {
            source: source.clone(),
            format: MediaFormat::File,
        };
        let data = client.media().get_media_content(&request, false).await?;
        Ok(save(
            dir,
            &name,
            &data,
            ev.origin_server_ts.to_system_time(),
        )?)
    }
}

/// Creates the download directory if it does not exist. As in the Python version only the last
/// component of the path is created.
pub(crate) fn prepare_directory(dir: &Path) -> io::Result<()> {
    match fs::metadata(dir) {
        Ok(meta) if !meta.is_dir() => Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            "a file with this name exists",
        )),
        Ok(meta) if meta.permissions().readonly() => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the directory is not writable",
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir(dir),
        Err(e) => Err(e),
    }
}

/// Media source and file name given by the sender, None if the message has no media file.
fn media_of(msgtype: &MessageType) -> Option<(&MediaSource, &str)> {
    match msgtype {
        MessageType::Audio(c) => Some((&c.source, c.filename())),
        MessageType::File(c) => Some((&c.source, c.filename())),
        MessageType::Image(c) => Some((&c.source, c.filename())),
        MessageType::Video(c) => Some((&c.source, c.filename())),
        _ => None,
    }
}

/// Derives the name of the file, without directory.
/// The name given by the sender cannot be trusted, it can be any string. The returned name is
/// always a single path component, so that nothing is written outside of the download directory.
fn media_file_name(
    naming: DownloadMediaName,
    source_name: &str,
    event_id: &str,
) -> io::Result<String> {
    let name = match naming {
        DownloadMediaName::Source => source_name.to_owned(),
        DownloadMediaName::Clean => {
            let clean: String = source_name
                .chars()
                .map(|c| {
                    if c.is_alphanumeric() || CLEAN_CHARS.contains(c) {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            match clean.as_str() {
                "" | "." | ".." => "_".to_owned(),
                _ => clean,
            }
        }
        // event ids of room version 3 can contain '/'
        DownloadMediaName::EventId => event_id.replace(['/', '\\'], "_"),
        DownloadMediaName::Time => chrono::Local::now().format("%Y%m%d_%H%M%S_%6f").to_string(),
    };
    let mut components = Path::new(&name).components();
    match (components.next(), components.next()) {
        // The comparison catches what components() normalizes, e.g. a trailing slash.
        (Some(Component::Normal(c)), None) if c == name.as_str() => Ok(name),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a valid file name",
        )),
    }
}

/// Saves the data in a new file and returns its path. Never overwrites a file: if the name is
/// taken, a counter is added in front of the extension.
fn save(dir: &Path, name: &str, data: &[u8], modified: Option<SystemTime>) -> io::Result<PathBuf> {
    let (mut file, path) = create_new_file(dir, name)?;
    if let Err(e) = file.write_all(data) {
        // do not leave a truncated file behind
        drop(file);
        let _ = fs::remove_file(&path);
        return Err(e);
    }
    // like the Python version, set the file time to the time of the message
    if let Some(time) = modified {
        if let Err(e) = file.set_modified(time) {
            warn!("Could not set the modification time of {:?}: {}", path, e);
        }
    }
    Ok(path)
}

fn create_new_file(dir: &Path, name: &str) -> io::Result<(File, PathBuf)> {
    let (stem, ext) = match name.rsplit_once('.') {
        // ".bashrc" has no extension
        Some((stem, ext)) if !stem.is_empty() => (stem, format!(".{ext}")),
        _ => (name, String::new()),
    };
    let mut path = dir.join(name);
    let mut counter = 0u32;
    loop {
        // create_new() is atomic and does not follow symbolic links
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((file, path)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                path = dir.join(format!("{stem}_{counter}{ext}"));
                counter += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const EVENT_ID: &str = "$ab/c+d";

    /// Empty directory that is removed at the end of the test.
    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("mcrs-{}-{}", name, std::process::id()));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_clean_name() {
        let clean = |s| media_file_name(DownloadMediaName::Clean, s, EVENT_ID).unwrap();
        // example of the Python documentation
        assert_eq!(clean("image(1)!.jpg"), "image_1__.jpg");
        assert_eq!(clean("Grüße ~$1.txt"), "Grüße ~$1.txt");
        assert_eq!(clean("../../.bashrc"), ".._.._.bashrc");
        assert_eq!(clean("a\\b:c\0d\n"), "a_b_c_d_");
        for s in ["", ".", ".."] {
            assert_eq!(clean(s), "_");
        }
    }

    #[test]
    fn test_source_name_must_not_contain_a_path() {
        let source = |s| media_file_name(DownloadMediaName::Source, s, EVENT_ID);
        assert_eq!(source("image(1)!.jpg").unwrap(), "image(1)!.jpg");
        for s in ["", ".", "..", "../x", "/etc/x", "a/b", "a/", "./a", "a/."] {
            assert!(source(s).is_err(), "{s:?} must be rejected");
        }
    }

    #[test]
    fn test_event_id_and_time_name_ignore_source_name() {
        let name = media_file_name(DownloadMediaName::EventId, "../x", EVENT_ID).unwrap();
        assert_eq!(name, "$ab_c+d");
        let name = media_file_name(DownloadMediaName::Time, "../x", EVENT_ID).unwrap();
        // e.g. 20231012_152234_266600
        assert_eq!(name.len(), 22);
        assert!(name.chars().all(|c| c.is_ascii_digit() || c == '_'));
    }

    #[test]
    fn test_save_does_not_overwrite() {
        let dir = TestDir::new("save");
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
        for (name, expected) in [
            ("a.b.txt", "a.b.txt"),
            ("a.b.txt", "a.b_0.txt"),
            ("a.b.txt", "a.b_1.txt"),
            ("foo", "foo"),
            ("foo", "foo_0"),
            (".rc", ".rc"),
            (".rc", ".rc_0"),
        ] {
            let path = save(&dir.0, name, expected.as_bytes(), Some(time)).unwrap();
            assert_eq!(path, dir.0.join(expected));
        }
        // the content shows that no file was overwritten
        for expected in ["a.b.txt", "a.b_0.txt", "a.b_1.txt", "foo", "foo_0"] {
            let path = dir.0.join(expected);
            assert_eq!(fs::read_to_string(&path).unwrap(), expected);
            assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), time);
        }
    }

    #[test]
    fn test_prepare_directory() {
        let dir = TestDir::new("prepare");
        let media = dir.0.join("media");
        prepare_directory(&media).unwrap(); // creates it
        prepare_directory(&media).unwrap(); // exists already
        assert!(media.is_dir());
        assert!(prepare_directory(&dir.0.join("no/media")).is_err());
        let file = dir.0.join("file");
        fs::write(&file, "").unwrap();
        assert!(prepare_directory(&file).is_err());
    }
}
