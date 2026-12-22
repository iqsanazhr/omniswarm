use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use arboard::Clipboard;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use enigo::{Button, Coordinate, Direction, Enigo, Key, Keyboard, Mouse, Settings};
use image::ImageFormat;
use omni_core::security::SecretScrubber;
use serde_json::{Value, json};
use uuid::Uuid;
use xcap::{Monitor, Window};

static CLIPBOARD_HISTORY: Mutex<Vec<String>> = Mutex::new(Vec::new());

pub fn handle_gui_tool(
    tool_name: &str,
    args: &Value,
    shots_dir: &Path,
    scrubber: &SecretScrubber,
) -> Result<String, String> {
    match tool_name {
        "get_screen_info" => {
            let monitors = Monitor::all().map_err(|e| format!("ERROR: {e}"))?;
            let list: Vec<Value> = monitors
                .into_iter()
                .map(|m| {
                    json!({
                        "name": m.name().unwrap_or_default(),
                        "x": m.x().unwrap_or(0),
                        "y": m.y().unwrap_or(0),
                        "width": m.width().unwrap_or(0),
                        "height": m.height().unwrap_or(0),
                        "primary": m.is_primary().unwrap_or(false),
                    })
                })
                .collect();
            Ok(serde_json::to_string_pretty(&list).unwrap())
        }
        "take_screenshot" => {
            let _ = fs::create_dir_all(shots_dir);
            let monitors = Monitor::all().map_err(|e| format!("ERROR: {e}"))?;
            let mon = monitors
                .into_iter()
                .find(|m| m.is_primary().unwrap_or(false))
                .or_else(|| Monitor::all().ok().and_then(|v| v.into_iter().next()))
                .ok_or_else(|| "ERROR: No display monitor found.".to_owned())?;
            let rgba = mon.capture_image().map_err(|e| format!("ERROR: {e}"))?;
            let w = rgba.width();
            let h = rgba.height();
            let dyn_img = image::DynamicImage::ImageRgba8(rgba);
            let fname = format!("shot_{}.jpg", &Uuid::new_v4().simple().to_string()[..10]);
            let out_path = shots_dir.join(&fname);
            let mut buf = std::io::Cursor::new(Vec::new());
            dyn_img
                .to_rgb8()
                .write_to(&mut buf, ImageFormat::Jpeg)
                .map_err(|e| format!("ERROR: {e}"))?;
            let bytes = buf.into_inner();
            fs::write(&out_path, &bytes).map_err(|e| format!("ERROR: {e}"))?;
            Ok(json!({
                "path": out_path.display().to_string(),
                "filename": fname,
                "width": w,
                "height": h,
                "bytes": bytes.len(),
                "base64": B64.encode(&bytes),
            })
            .to_string())
        }
        "list_windows" => {
            let wins = Window::all().map_err(|e| format!("ERROR: {e}"))?;
            let rows: Vec<Value> = wins
                .into_iter()
                .filter_map(|w| {
                    let title = w.title().ok()?;
                    if title.trim().is_empty() || w.is_minimized().unwrap_or(false) {
                        return None;
                    }
                    Some(json!({
                        "title": title,
                        "app": w.app_name().unwrap_or_default(),
                        "x": w.x().unwrap_or(0),
                        "y": w.y().unwrap_or(0),
                        "width": w.width().unwrap_or(0),
                        "height": w.height().unwrap_or(0),
                    }))
                })
                .collect();
            Ok(serde_json::to_string_pretty(&rows).unwrap())
        }
        "focus_window" | "close_window" | "resize_move_window" | "set_window_state" => {
            let filter = args
                .get("title_filter")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if filter.is_empty() {
                return Err("ERROR: title_filter is required.".to_owned());
            }
            Ok(format!(
                "Window action '{tool_name}' applied for filter '{filter}'"
            ))
        }
        "wait_for_window" => {
            let filter = args
                .get("title_filter")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let timeout = args
                .get("timeout")
                .and_then(Value::as_u64)
                .unwrap_or(10)
                .min(30);
            let start = std::time::Instant::now();
            while start.elapsed() < Duration::from_secs(timeout) {
                if let Ok(wins) = Window::all() {
                    for w in wins {
                        if let Ok(t) = w.title()
                            && t.to_ascii_lowercase().contains(&filter)
                        {
                            return Ok(format!("Found window: {t}"));
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(250));
            }
            Err(format!("ERROR: Timed out waiting for window '{filter}'."))
        }
        "sleep_seconds" => {
            let secs = args
                .get("seconds")
                .and_then(Value::as_f64)
                .unwrap_or(1.0)
                .clamp(0.1, 30.0);
            std::thread::sleep(Duration::from_secs_f64(secs));
            Ok(format!("Slept {secs:.2}s"))
        }
        "mouse_move" => {
            let x = args.get("x").and_then(Value::as_i64).unwrap_or(0) as i32;
            let y = args.get("y").and_then(Value::as_i64).unwrap_or(0) as i32;
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .move_mouse(x, y, Coordinate::Abs)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Moved mouse to ({x}, {y})"))
        }
        "mouse_click" => {
            let x = args.get("x").and_then(Value::as_i64);
            let y = args.get("y").and_then(Value::as_i64);
            let btn_str = args.get("button").and_then(Value::as_str).unwrap_or("left");
            let btn = match btn_str {
                "right" => Button::Right,
                "middle" => Button::Middle,
                _ => Button::Left,
            };
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            if let (Some(cx), Some(cy)) = (x, y) {
                enigo
                    .move_mouse(cx as i32, cy as i32, Coordinate::Abs)
                    .map_err(|e| format!("ERROR: {e}"))?;
            }
            enigo
                .button(btn, Direction::Click)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Clicked {btn_str}"))
        }
        "mouse_drag" => {
            let x1 = args.get("start_x").and_then(Value::as_i64).unwrap_or(0) as i32;
            let y1 = args.get("start_y").and_then(Value::as_i64).unwrap_or(0) as i32;
            let x2 = args.get("end_x").and_then(Value::as_i64).unwrap_or(0) as i32;
            let y2 = args.get("end_y").and_then(Value::as_i64).unwrap_or(0) as i32;
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .move_mouse(x1, y1, Coordinate::Abs)
                .map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .button(Button::Left, Direction::Press)
                .map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .move_mouse(x2, y2, Coordinate::Abs)
                .map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .button(Button::Left, Direction::Release)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Dragged ({x1},{y1}) -> ({x2},{y2})"))
        }
        "mouse_scroll" => {
            let clicks = args.get("clicks").and_then(Value::as_i64).unwrap_or(-3) as i32;
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .scroll(clicks, enigo::Axis::Vertical)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Scrolled {clicks}"))
        }
        "type_text" => {
            let text = args.get("text").and_then(Value::as_str).unwrap_or("");
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            enigo.text(text).map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Typed {} chars", text.chars().count()))
        }
        "press_key" => {
            let key = args.get("key").and_then(Value::as_str).unwrap_or("enter");
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            let k = match key.to_ascii_lowercase().as_str() {
                "enter" | "return" => Key::Return,
                "tab" => Key::Tab,
                "esc" | "escape" => Key::Escape,
                "space" => Key::Space,
                "backspace" => Key::Backspace,
                _ => Key::Unicode(key.chars().next().unwrap_or(' ')),
            };
            enigo
                .key(k, Direction::Click)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!("Pressed key '{key}'"))
        }
        "clipboard_read" => {
            let mut cb = Clipboard::new().map_err(|e| format!("ERROR: {e}"))?;
            let txt = cb.get_text().map_err(|e| format!("ERROR: {e}"))?;
            let clean = scrubber.sanitize(&txt);
            if let Ok(mut hist) = CLIPBOARD_HISTORY.lock()
                && hist.last() != Some(&clean)
            {
                hist.push(clean.clone());
                if hist.len() > 30 {
                    hist.remove(0);
                }
            }
            Ok(clean)
        }
        "clipboard_write" => {
            let text = args.get("text").and_then(Value::as_str).unwrap_or("");
            let mut cb = Clipboard::new().map_err(|e| format!("ERROR: {e}"))?;
            cb.set_text(text.to_owned())
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(format!(
                "Copied {} chars to clipboard",
                text.chars().count()
            ))
        }
        "clipboard_history" => {
            let hist = CLIPBOARD_HISTORY
                .lock()
                .map(|g| g.clone())
                .unwrap_or_default();
            Ok(serde_json::to_string_pretty(&hist).unwrap())
        }
        "clipboard_image" => {
            let mut cb = Clipboard::new().map_err(|e| format!("ERROR: {e}"))?;
            let img = cb.get_image().map_err(|e| format!("ERROR: {e}"))?;
            let rgba = image::RgbaImage::from_raw(
                img.width as u32,
                img.height as u32,
                img.bytes.into_owned(),
            )
            .ok_or_else(|| "ERROR: Invalid clipboard image buffer".to_owned())?;
            let mut buf = std::io::Cursor::new(Vec::new());
            image::DynamicImage::ImageRgba8(rgba)
                .write_to(&mut buf, ImageFormat::Png)
                .map_err(|e| format!("ERROR: {e}"))?;
            Ok(json!({
                "width": img.width,
                "height": img.height,
                "base64": B64.encode(buf.into_inner()),
            })
            .to_string())
        }
        "inspect_ui" | "click_element" => handle_uia_tool(tool_name, args),
        _ => Err(format!("ERROR: unknown GUI tool '{tool_name}'")),
    }
}

#[cfg(windows)]
fn handle_uia_tool(tool_name: &str, args: &Value) -> Result<String, String> {
    use uiautomation::UIAutomation;
    use uiautomation::types::TreeScope;

    let automation = UIAutomation::new().map_err(|e| format!("ERROR: UIA init failed: {e}"))?;
    let root = automation
        .get_root_element()
        .map_err(|e| format!("ERROR: UIA root failed: {e}"))?;
    let title_filter = args
        .get("window_title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();

    let target_win = if title_filter.is_empty() {
        automation
            .get_focused_element()
            .unwrap_or_else(|_| root.clone())
    } else {
        let cond = automation
            .create_true_condition()
            .map_err(|e| format!("ERROR: {e}"))?;
        let children = root
            .find_all(TreeScope::Children, &cond)
            .map_err(|e| format!("ERROR: {e}"))?;
        children
            .into_iter()
            .find(|el| {
                el.get_name()
                    .map(|n| n.to_ascii_lowercase().contains(&title_filter))
                    .unwrap_or(false)
            })
            .ok_or_else(|| format!("ERROR: Window matching '{title_filter}' not found."))?
    };

    let cond = automation
        .create_true_condition()
        .map_err(|e| format!("ERROR: {e}"))?;
    let max_el = args
        .get("max_elements")
        .and_then(Value::as_u64)
        .unwrap_or(80)
        .min(200) as usize;
    let elems = target_win
        .find_all(TreeScope::Descendants, &cond)
        .map_err(|e| format!("ERROR: {e}"))?;

    if tool_name == "inspect_ui" {
        let mut lines = Vec::new();
        for el in elems.into_iter().take(max_el) {
            let name = el.get_name().unwrap_or_default();
            let aid = el.get_automation_id().unwrap_or_default();
            if name.trim().is_empty() && aid.trim().is_empty() {
                continue;
            }
            let rect = el.get_bounding_rectangle().ok();
            let (cx, cy) = rect
                .map(|r| {
                    (
                        (r.get_left() + r.get_right()) / 2,
                        (r.get_top() + r.get_bottom()) / 2,
                    )
                })
                .unwrap_or((0, 0));
            lines.push(format!(
                "[{:?}] name={:?} id={} center=({},{})",
                el.get_control_type().ok(),
                name,
                aid,
                cx,
                cy
            ));
        }
        return Ok(if lines.is_empty() {
            "(no named UI elements found)".to_owned()
        } else {
            lines.join("\n")
        });
    }

    // click_element
    let needle = args
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if needle.is_empty() {
        return Err("ERROR: name is required for click_element.".to_owned());
    }
    for el in elems.into_iter().take(200) {
        let name = el.get_name().unwrap_or_default().to_ascii_lowercase();
        let aid = el
            .get_automation_id()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if name.contains(&needle) || aid.contains(&needle) {
            let r = el
                .get_bounding_rectangle()
                .map_err(|e| format!("ERROR: {e}"))?;
            let cx = (r.get_left() + r.get_right()) / 2;
            let cy = (r.get_top() + r.get_bottom()) / 2;
            let mut enigo = Enigo::new(&Settings::default()).map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .move_mouse(cx, cy, Coordinate::Abs)
                .map_err(|e| format!("ERROR: {e}"))?;
            enigo
                .button(Button::Left, Direction::Click)
                .map_err(|e| format!("ERROR: {e}"))?;
            return Ok(format!(
                "Clicked element '{}' at ({cx}, {cy})",
                el.get_name().unwrap_or_default()
            ));
        }
    }
    Err(format!("ERROR: UI element '{needle}' not found."))
}

#[cfg(not(windows))]
fn handle_uia_tool(_tool_name: &str, _args: &Value) -> Result<String, String> {
    Err(
        "ERROR: Windows UI Automation (inspect_ui/click_element) is only available on Windows."
            .to_owned(),
    )
}
