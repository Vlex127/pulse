//! Shared inline styles for the HTML emails. Email clients strip external CSS,
//! so every value is inline and tables carry the layout.
use chrono::Local;
use std::fmt::Write as _;

pub const SANS: &str = "-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Arial,sans-serif";
pub const MONO: &str = "ui-monospace,SFMono-Regular,Menlo,Consolas,monospace";
pub const INK: &str = "#1c1e20";
pub const MUTED: &str = "#6b7075";
pub const FAINT: &str = "#7d8387"; // darkened from #9aa0a4 so 11px hints stay readable on white
pub const LINE: &str = "#e2ded6";
pub const PAPER: &str = "#f4f2ed";
pub const SURFACE: &str = "#ffffff";
pub const ACCENT: &str = "#2f6f5e";
pub const WARN: &str = "#b0533a";
pub const GOOD: &str = "#2f6f5e";
pub const NEUTRAL_BAR: &str = "#d8d5cd";

pub fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Full document so the paper background reaches the edges (also when opened in a browser)
/// and phones get a proper viewport. Declared light-only so the palette isn't auto-inverted.
pub fn doc_open() -> String {
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <meta name=\"color-scheme\" content=\"light\">\
         <meta name=\"supported-color-schemes\" content=\"light\">\
         <title>pulse</title></head>\
         <body style=\"margin:0;padding:0;background:{paper};-webkit-text-size-adjust:100%\">\
         <div style=\"background:{paper};padding:24px 12px;font-family:{sans};color:{ink}\">\
         <div style=\"max-width:680px;margin:0 auto\">",
        paper = PAPER,
        sans = SANS,
        ink = INK
    )
}

pub fn doc_close() -> &'static str {
    "</div></div></body></html>"
}

pub fn header(title: &str, meta: &str) -> String {
    format!(
        "<div style=\"padding-bottom:16px;border-bottom:1px solid {}\">\
         <div style=\"font-size:12px;color:{};margin-bottom:8px\">\
           <span style=\"display:inline-block;width:7px;height:7px;border-radius:50%;background:{};margin-right:8px\"></span>pulse\
         </div>\
         <h1 style=\"font-size:24px;line-height:1.25;font-weight:500;margin:0;color:{}\">{}</h1>\
         <div style=\"font-size:13px;color:{};margin-top:6px\">{}</div>\
         </div>",
        LINE,
        MUTED,
        ACCENT,
        INK,
        esc(title),
        MUTED,
        esc(meta)
    )
}

pub fn section(h: &mut String, title: &str) {
    let _ = write!(
        h,
        "<h2 style=\"font-size:13px;font-weight:500;color:{};margin:28px 0 10px;\
         padding-bottom:8px;border-bottom:1px solid {}\">{}</h2>",
        MUTED,
        LINE,
        esc(title)
    );
}

/// Rounded card around a table. The border and radius live on a wrapper div because
/// `border-radius` is ignored on a table with `border-collapse: collapse`.
/// The table's -1px bottom margin hides the last row's divider under the wrapper's border.
pub fn table_open(h: &mut String) {
    let _ = write!(
        h,
        "<div style=\"border:1px solid {};border-radius:10px;background:{};overflow:hidden\">\
         <table style=\"width:100%;border-collapse:collapse;margin-bottom:-1px\">",
        LINE, SURFACE
    );
}

pub fn table_close(h: &mut String) {
    h.push_str("</table></div>");
}

pub fn kv(h: &mut String, label: &str, value: &str) {
    let _ = write!(
        h,
        "<tr><td style=\"padding:8px 12px;color:{};font-size:13px;white-space:nowrap;\
         border-bottom:1px solid {}\">{}</td>\
         <td align=\"right\" style=\"padding:8px 12px;font-size:13px;color:{};\
         font-variant-numeric:tabular-nums;border-bottom:1px solid {}\"><b>{}</b></td></tr>",
        MUTED,
        LINE,
        esc(label),
        INK,
        LINE,
        esc(value)
    );
}

pub fn note(h: &mut String, text: &str, color: &str) {
    let _ = write!(
        h,
        "<p style=\"margin:0;padding:12px;background:{};border:1px solid {};\
         border-radius:10px;color:{};font-size:13px\">{}</p>",
        SURFACE,
        LINE,
        color,
        esc(text)
    );
}

/// Row of summary tiles: (label, big value, small sub-line). 3-4 tiles look best.
pub fn stats(h: &mut String, tiles: &[(&str, String, String)]) {
    if tiles.is_empty() {
        return;
    }
    let n = tiles.len();
    let w = 100 / n;
    h.push_str(
        "<table role=\"presentation\" width=\"100%\" cellpadding=\"0\" cellspacing=\"0\" \
         style=\"border-collapse:collapse;margin:20px 0 0\"><tr>",
    );
    for (i, (label, value, sub)) in tiles.iter().enumerate() {
        let pl = if i == 0 { 0 } else { 4 };
        let pr = if i == n - 1 { 0 } else { 4 };
        let _ = write!(
            h,
            "<td width=\"{w}%\" valign=\"top\" style=\"padding:0 {pr}px 0 {pl}px\">\
             <div style=\"background:{surface};border:1px solid {line};border-radius:10px;padding:12px 12px 10px\">\
             <div style=\"font-size:12px;color:{muted}\">{label}</div>\
             <div style=\"font-size:22px;font-weight:500;color:{ink};margin:4px 0 2px;\
             font-variant-numeric:tabular-nums\">{value}</div>\
             <div style=\"font-size:12px;color:{faint}\">{sub}</div></div></td>",
            w = w,
            pr = pr,
            pl = pl,
            surface = SURFACE,
            line = LINE,
            muted = MUTED,
            ink = INK,
            faint = FAINT,
            label = esc(label),
            value = esc(value),
            sub = esc(sub)
        );
    }
    h.push_str("</tr></table>");
}

/// Percentage bar. Guards NaN and gives any non-zero value a visible sliver.
pub fn bar(pct: f64, color: &str) -> String {
    let p = if pct.is_finite() {
        pct.clamp(0.0, 100.0)
    } else {
        0.0
    };
    let w = if p > 0.0 { p.max(2.0) } else { 0.0 };
    format!(
        "<div style=\"background:{};height:8px;line-height:8px;font-size:0;border-radius:4px;overflow:hidden\">\
         <div style=\"background:{};width:{:.0}%;height:8px\">&nbsp;</div></div>",
        NEUTRAL_BAR, color, w
    )
}

pub fn delta_head(h: &mut String) {
    delta_head_labels(h, "today", "usual");
}

pub fn delta_head_labels(h: &mut String, current: &str, baseline: &str) {
    let _ = write!(
        h,
        "<tr style=\"font-size:11px;color:{}\">\
         <td style=\"padding:0 12px 6px 0\"></td>\
         <td align=\"right\" style=\"padding:0 12px 6px 0\">{}</td>\
         <td align=\"right\" style=\"padding:0 12px 6px 0\">{}</td>\
         <td style=\"padding:0 0 6px 12px\"></td></tr>",
        FAINT,
        esc(current),
        esc(baseline)
    );
}

pub fn delta_row(h: &mut String, label: &str, today: f64, base: f64, unit: &str, min_abs: f64) {
    let diff = today - base;
    let (arrow, color) = if diff >= min_abs && diff / base.max(0.001) >= 0.30 {
        ("▲", WARN)
    } else if diff <= -min_abs && diff / base.max(0.001) <= -0.30 {
        ("▼", GOOD)
    } else {
        ("≈", MUTED)
    };
    let pct = if base > 0.001 {
        format!("{:+.0}%", diff / base * 100.0)
    } else {
        "n/a".to_string()
    };
    let _ = write!(
        h,
        "<tr>\
         <td style=\"padding:8px 12px 8px 0;font-size:13px;color:{};white-space:nowrap;\
         border-bottom:1px solid {}\">{}</td>\
         <td align=\"right\" style=\"padding:8px 12px 8px 0;font-size:13px;color:{};\
         font-variant-numeric:tabular-nums;border-bottom:1px solid {}\"><b>{today:.1}{unit}</b></td>\
         <td align=\"right\" style=\"padding:8px 12px 8px 0;font-size:13px;color:{};\
         font-variant-numeric:tabular-nums;border-bottom:1px solid {}\">{base:.1}{unit}</td>\
         <td style=\"padding:8px 0 8px 12px;font-size:12px;color:{};white-space:nowrap;\
         border-bottom:1px solid {}\">{arrow} {pct}</td></tr>",
        MUTED,
        LINE,
        esc(label),
        INK,
        LINE,
        MUTED,
        LINE,
        color,
        LINE
    );
}

pub fn footer(h: &mut String) {
    let _ = write!(
        h,
        "<div style=\"margin-top:24px;padding-top:12px;border-top:1px solid {};\
         color:{};font-size:11px\">pulse &middot; generated {} &middot; local data, queued when offline</div>",
        LINE,
        FAINT,
        Local::now().format("%Y-%m-%d %H:%M")
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn esc_handles_markup() {
        assert_eq!(esc("a<b>&\"c"), "a&lt;b&gt;&amp;&quot;c");
    }

    #[test]
    fn bar_is_safe() {
        assert!(bar(150.0, ACCENT).contains("width:100%"));
        assert!(bar(f64::NAN, ACCENT).contains("width:0%"));
        assert!(bar(0.4, ACCENT).contains("width:2%"));
    }

    #[test]
    fn table_wrapper_balanced() {
        let mut h = String::new();
        table_open(&mut h);
        table_close(&mut h);
        assert_eq!(h.matches("<div").count(), h.matches("</div>").count());
    }
}
