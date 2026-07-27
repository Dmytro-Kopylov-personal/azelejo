use axum::response::Html;

/// Serves the Visual Flight Recorder HTML dashboard.
/// Embeds the file directly into the binary using `include_str!`.
pub async fn serve_recorder() -> Html<&'static str> {
    Html(include_str!("../../public/recorder.html"))
}
