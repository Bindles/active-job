use active_job::{Payload, Stats};

/// Escape every value that comes from a job before it reaches the page.
fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());

    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }

    out
}

/// One read-only page: counters, queues, retries and dead jobs.
pub(crate) fn index_page(stats: &Stats, retries: &[Payload], dead: &[Payload]) -> String {
    let mut page = String::with_capacity(4096);

    page.push_str(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>active-job</title><style>\
         body{font:15px/1.45 system-ui,sans-serif;margin:2rem;max-width:70rem}\
         h1{font-size:1.5rem}table{border-collapse:collapse;width:100%;margin:.5rem 0 1.5rem}\
         th,td{border-bottom:1px solid #ddd;padding:.35rem .5rem;text-align:left}\
         code{background:#f4f4f4;padding:.1rem .25rem}nav a{margin-right:1rem}\
         .num{text-align:right}</style></head><body>",
    );

    page.push_str("<h1>active-job</h1>");
    page.push_str(
        "<p>Sidekiq-compatible queues. The JSON routes need \
         <code>Authorization: Bearer &lt;token&gt;</code>.</p>",
    );

    page.push_str(
        "<table><thead><tr><th>Stat</th><th class=\"num\">Count</th></tr></thead><tbody>",
    );

    for (label, value) in [
        ("Processed", stats.processed),
        ("Failed", stats.failed),
        ("Scheduled", stats.scheduled),
        ("Retrying", stats.retrying),
        ("Dead", stats.dead),
    ] {
        page.push_str(&format!(
            "<tr><td>{label}</td><td class=\"num\">{value}</td></tr>"
        ));
    }

    page.push_str("</tbody></table>");

    page.push_str("<h2>Queues</h2><table><thead><tr><th>Queue</th><th class=\"num\">Ready</th></tr></thead><tbody>");

    if stats.queues.is_empty() {
        page.push_str("<tr><td colspan=\"2\">No queues.</td></tr>");
    }

    for (name, size) in &stats.queues {
        page.push_str(&format!(
            "<tr><td><code>{}</code></td><td class=\"num\">{size}</td></tr>",
            escape(name)
        ));
    }

    page.push_str("</tbody></table>");

    page.push_str("<h2>Retries</h2>");
    push_jobs(&mut page, retries);

    page.push_str("<h2>Dead</h2>");
    push_jobs(&mut page, dead);

    page.push_str("</body></html>");
    page
}

fn push_jobs(page: &mut String, jobs: &[Payload]) {
    page.push_str(
        "<table><thead><tr><th>Job</th><th>Queue</th><th>Attempts</th>\
         <th>Error</th><th>JID</th></tr></thead><tbody>",
    );

    if jobs.is_empty() {
        page.push_str("<tr><td colspan=\"5\">Nothing here.</td></tr>");
    }

    for job in jobs {
        let attempts = job.retry_count.map(|count| count.to_string());
        let attempts = attempts.as_deref().unwrap_or("-");
        let error = job.error_message.as_deref().unwrap_or("");

        page.push_str(&format!(
            "<tr><td><code>{}</code></td><td>{}</td><td class=\"num\">{}</td>\
             <td>{}</td><td><code>{}</code></td></tr>",
            escape(&job.class),
            escape(&job.queue),
            attempts,
            escape(error),
            escape(&job.jid)
        ));
    }

    page.push_str("</tbody></table>");
}
