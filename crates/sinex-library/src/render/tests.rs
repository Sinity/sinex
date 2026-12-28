use super::*;

#[devkit::test]
fn cache_names_carry_the_extension_of_the_type() {
    assert_eq!(
        cache_path(Path::new("/c"), "blake3:ab", "image/png"),
        PathBuf::from("/c/ab.png")
    );
    assert!(previewable("video/webm") && !previewable("audio/flac"));
}

#[devkit::test]
fn previews_are_made_with_ffmpeg_when_present() {
    if Command::new("ffmpeg").arg("-version").output().is_err() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("sinex-preview-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let input = dir.join("in.png");
    let made = Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=c=red:s=1024x768",
            "-frames:v",
            "1",
        ])
        .arg(&input)
        .output()
        .unwrap();
    assert!(made.status.success());
    let out = dir.join("p.webp");
    make_preview(&input, &out).unwrap();
    assert!(std::fs::metadata(&out).unwrap().len() > 0);
    std::fs::remove_dir_all(&dir).unwrap();
}
