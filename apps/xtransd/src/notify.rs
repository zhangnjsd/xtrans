//! Desktop notifications over freedesktop.org D-Bus; silent when no server runs.

/// Shows a low-urgency notification; failures are logged at debug level because
/// a missing notification daemon must never affect transfers.
pub fn show(summary: &str, body: &str) {
    let mut notification = notify_rust::Notification::new();
    notification.summary(summary).body(body).appname("xtrans");
    let handle = notification.timeout(notify_rust::Timeout::Milliseconds(6000));
    match handle.show() {
        Ok(_) => {}
        Err(error) => tracing::debug!(%error, "desktop notification unavailable"),
    }
}
