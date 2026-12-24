//! Inline image downscaling for chat requests.
//!
//! Vision clients inline images as base64 data URLs inside
//! `messages[].content[]`. Base64 inflates bytes by ~33%, and a phone or
//! camera photo routinely runs several megabytes, which hits two limits at
//! once: the relay accepts bodies up to `MAX_REQUEST`, and each accepted body
//! is forwarded to a worker as one WebSocket frame. To keep prompts small
//! without asking callers to compress first, oversized inline images are
//! re-encoded to fit within `MAX_IMAGE_EDGE` on the long side (JPEG, quality
//! `JPEG_QUALITY`) before routing.
//!
//! Best-effort by design: images already within the edge limit, remote URLs,
//! and anything we cannot decode are left byte-for-byte as sent. A decoding
//! problem must never fail or alter an otherwise valid request.

use std::io::Cursor;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use image::{DynamicImage, ImageReader, Limits, Rgb, RgbImage};
use serde_json::Value;

/// Longest side (in pixels) an inline image is downscaled to.
pub const MAX_IMAGE_EDGE: u32 = 1024;
/// JPEG quality used when re-encoding a downscaled image.
pub const JPEG_QUALITY: u8 = 80;

/// Walk the request's `messages[].content[]` and downscale inline base64
/// `image_url` data URLs in place. Returns the number of images rewritten.
/// Non-image parts, string content, remote URLs and undecodable payloads are
/// left untouched.
pub fn downscale_images(body: &mut Value) -> usize {
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return 0;
    };
    let mut rewritten = 0;
    for message in messages.iter_mut() {
        let Some(parts) = message.get_mut("content").and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts.iter_mut() {
            if part.get("type").and_then(Value::as_str) != Some("image_url") {
                continue;
            }
            let Some(url) = part.pointer("/image_url/url").and_then(Value::as_str) else {
                continue;
            };
            let Some(replacement) = downscale_data_url(url) else {
                continue;
            };
            if let Some(slot) = part.pointer_mut("/image_url/url") {
                *slot = Value::String(replacement);
                rewritten += 1;
            }
        }
    }
    rewritten
}

/// Downscale one `data:<mime>;base64,<payload>` URL if its decoded image is
/// larger than `MAX_IMAGE_EDGE` on either side. Returns the replacement URL,
/// or None when the image should stay exactly as sent.
fn downscale_data_url(url: &str) -> Option<String> {
    let rest = url.strip_prefix("data:")?;
    let (meta, payload) = rest.split_once(',')?;
    if !meta.contains(";base64") {
        return None;
    }
    // Tolerate line-wrapped base64 payloads.
    let cleaned: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    let bytes = STANDARD.decode(cleaned.as_bytes()).ok()?;
    let reader = || ImageReader::new(Cursor::new(&bytes)).with_guessed_format().ok();
    // Clients re-send every earlier image on each turn, and most are already
    // small. Read the size from the header alone so those cost no pixel decode.
    let (width, height) = reader()?.into_dimensions().ok()?;
    if width <= MAX_IMAGE_EDGE && height <= MAX_IMAGE_EDGE {
        return None;
    }
    let mut reader = reader()?;
    reader.limits(Limits::default());
    #[cfg(test)]
    tests::PIXEL_DECODES.with(|count| count.set(count.get() + 1));
    let decoded = reader.decode().ok()?;
    let resized = decoded.resize(MAX_IMAGE_EDGE, MAX_IMAGE_EDGE, FilterType::Lanczos3);
    let rgb = flatten_on_white(&resized);
    let mut out = Vec::new();
    JpegEncoder::new_with_quality(&mut out, JPEG_QUALITY)
        .encode_image(&rgb)
        .ok()?;
    let replacement = format!("data:image/jpeg;base64,{}", STANDARD.encode(&out));
    // Never hand back a "downscale" that came out bigger than the original.
    if replacement.len() < url.len() {
        Some(replacement)
    } else {
        None
    }
}

/// Drop alpha by compositing the image onto white, so transparent pixels do
/// not turn black when re-encoded as JPEG.
fn flatten_on_white(image: &DynamicImage) -> RgbImage {
    let rgba = image.to_rgba8();
    let (width, height) = rgba.dimensions();
    let mut rgb = RgbImage::new(width, height);
    for (dst, src) in rgb.pixels_mut().zip(rgba.pixels()) {
        let alpha = src[3] as u32;
        let blend = |channel: u8| -> u8 {
            ((channel as u32 * alpha + 255 * (255 - alpha)) / 255) as u8
        };
        *dst = Rgb([blend(src[0]), blend(src[1]), blend(src[2])]);
    }
    rgb
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::Cell;

    thread_local! {
        /// Full pixel decodes done on this thread, so tests can prove that
        /// small images are judged by their header alone.
        pub(super) static PIXEL_DECODES: Cell<usize> = const { Cell::new(0) };
    }

    fn pixel_decodes() -> usize {
        PIXEL_DECODES.with(Cell::get)
    }

    /// Encode a photographic-like noisy RGB image of the given size as a
    /// base64 PNG data URL (noise keeps PNG from compressing unrealistically).
    fn png_data_url(width: u32, height: u32) -> String {
        let mut seed: u64 = 0x9e3779b97f4a7c15 ^ ((width as u64) << 32) ^ height as u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as u8
        };
        let image = RgbImage::from_fn(width, height, |_, _| {
            Rgb([next(), next(), next()])
        });
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), image::ImageFormat::Png)
            .unwrap();
        format!("data:image/png;base64,{}", STANDARD.encode(&bytes))
    }

    fn decode_dimensions(url: &str) -> (u32, u32) {
        let payload = url.split_once(',').unwrap().1;
        let bytes = STANDARD.decode(payload).unwrap();
        let image = ImageReader::new(Cursor::new(&bytes))
            .with_guessed_format()
            .unwrap()
            .decode()
            .unwrap();
        (image.width(), image.height())
    }

    #[test]
    fn oversized_png_is_downscaled_as_jpeg() {
        let big = png_data_url(2048, 1024);
        let mut body = json!({"messages": [
            {"role": "user", "content": [
                {"type": "text", "text": "look at this"},
                {"type": "image_url", "image_url": {"url": big}}
            ]}
        ]});
        assert_eq!(downscale_images(&mut body), 1);
        let url = body["messages"][0]["content"][1]["image_url"]["url"].as_str().unwrap();
        assert!(url.starts_with("data:image/jpeg;base64,"), "re-encoded as JPEG");
        assert!(url.len() < big.len(), "must shrink");
        assert_eq!(decode_dimensions(url), (1024, 512), "aspect preserved, long side capped");
        assert_eq!(body["messages"][0]["content"][0]["text"], "look at this");
    }

    #[test]
    fn small_image_is_left_untouched() {
        let small = png_data_url(320, 240);
        let mut body = json!({"messages": [
            {"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": small.clone()}}
            ]}
        ]});
        assert_eq!(downscale_images(&mut body), 0);
        assert_eq!(body["messages"][0]["content"][0]["image_url"]["url"], small);
    }

    #[test]
    fn small_images_are_sized_from_the_header_without_decoding_pixels() {
        let small = png_data_url(1000, 750);
        let before = pixel_decodes();
        assert_eq!(downscale_data_url(&small), None);
        assert_eq!(pixel_decodes(), before, "a small image must not be decoded");

        // The header alone decides: a small header over corrupt pixel data is
        // skipped the same way, because the pixels are never read.
        let payload = STANDARD.decode(small.split_once(',').unwrap().1).unwrap();
        let mut corrupt = payload[..64].to_vec();
        corrupt.extend(std::iter::repeat_n(0xAB, 4096));
        let corrupt_url = format!("data:image/png;base64,{}", STANDARD.encode(&corrupt));
        assert_eq!(downscale_data_url(&corrupt_url), None);
        assert_eq!(pixel_decodes(), before);

        // An oversized image still gets its one full decode.
        assert!(downscale_data_url(&png_data_url(1500, 1000)).is_some());
        assert_eq!(pixel_decodes(), before + 1);
    }

    #[test]
    fn text_only_and_malformed_requests_are_untouched() {
        let mut text_only = json!({"messages": [
            {"role": "user", "content": "just words"}
        ]});
        assert_eq!(downscale_images(&mut text_only), 0);
        assert_eq!(text_only["messages"][0]["content"], "just words");

        let mut no_messages = json!({"model": "m"});
        assert_eq!(downscale_images(&mut no_messages), 0);

        let mut remote = json!({"messages": [
            {"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "https://example.com/x.png"}}
            ]}
        ]});
        assert_eq!(downscale_images(&mut remote), 0);
        assert_eq!(
            remote["messages"][0]["content"][0]["image_url"]["url"],
            "https://example.com/x.png"
        );

        let mut invalid = json!({"messages": [
            {"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,not-base64!!"}}
            ]}
        ]});
        assert_eq!(downscale_images(&mut invalid), 0);
        assert_eq!(
            invalid["messages"][0]["content"][0]["image_url"]["url"],
            "data:image/png;base64,not-base64!!"
        );
    }

    #[test]
    fn multiple_images_rewrite_independently() {
        let big = png_data_url(4000, 1000);
        let small = png_data_url(64, 64);
        let mut body = json!({"messages": [
            {"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": big}},
                {"type": "image_url", "image_url": {"url": small.clone()}},
                {"type": "image_url", "image_url": {"url": png_data_url(1500, 1500)}}
            ]}
        ]});
        assert_eq!(downscale_images(&mut body), 2);
        let parts = body["messages"][0]["content"].as_array().unwrap();
        let first = parts[0]["image_url"]["url"].as_str().unwrap();
        assert_eq!(decode_dimensions(first), (1024, 256));
        assert_eq!(parts[1]["image_url"]["url"], small);
        let third = parts[2]["image_url"]["url"].as_str().unwrap();
        assert_eq!(decode_dimensions(third), (1024, 1024));
    }
}
